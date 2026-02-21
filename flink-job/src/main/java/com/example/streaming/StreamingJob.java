package com.example.streaming;

import com.example.streaming.functions.*;
import com.example.streaming.model.*;
import com.example.streaming.util.JsonUtil;
import com.example.streaming.util.TimeUtil;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;

public class StreamingJob {
    // Topics
    private static final String TOPIC_CLICKSTREAM = "clickstream.raw.v1";
    private static final String TOPIC_ORDERS = "orders.raw.v1";
    private static final String TOPIC_DLQ_EVENTS = "events.dlq.v1";
    private static final String TOPIC_METRICS_1M = "metrics.1m.v1";
    private static final String TOPIC_DLQ_1M = "dlq.1m.v1";
    private static final String TOPIC_ALERTS = "alerts.v1";

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);

        final String bootstrap = params.get("bootstrap.servers", "kafka:9092");
        final String groupId = params.get("group.id", "flink-streaming-demo");
        final String runId = params.get("run.id", Optional.ofNullable(System.getenv("RUN_ID")).orElse("demo"));

        final int watermarkSeconds = params.getInt("watermark.seconds", 10);
        final int allowedLatenessMinutes = params.getInt("allowed.lateness.minutes", 2);
        final int parallelism = params.getInt("parallelism", 2);
        final long dlqAlertThreshold = params.getLong("dlq.alert.threshold", 50L);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        // Checkpoint for Kafka exactly-once sink
        env.enableCheckpointing(10_000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(5_000);
        env.getCheckpointConfig().setCheckpointTimeout(60_000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(10, org.apache.flink.api.common.time.Time.seconds(10)));

        // 1) Source: Kafka raw topics
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(Arrays.asList(TOPIC_CLICKSTREAM, TOPIC_ORDERS))
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-raw");

        // 2) Parse/validate -> main(Event) + side(DLQ)
        OutputTag<DlqEvent> parseDlqTag = new OutputTag<>("parse-dlq") {};
        SingleOutputStreamOperator<Event> parsed = raw
                .process(new ParseAndValidateFn(parseDlqTag))
                .name("parse-validate");

        DataStream<DlqEvent> parseDlq = parsed.getSideOutput(parseDlqTag);

        // 3) Watermark + dedup
        WatermarkStrategy<Event> eventWm = WatermarkStrategy
                .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(watermarkSeconds))
                .withTimestampAssigner(new SerializableTimestampAssigner<Event>() {
                    @Override
                    public long extractTimestamp(Event e, long recordTimestamp) {
                        return e.getEventTimeEpochMillis();
                    }
                });

        DataStream<Event> withWm = parsed
                .assignTimestampsAndWatermarks(eventWm)
                .name("event-time-wm");

        DataStream<Event> deduped = withWm
                .keyBy(new org.apache.flink.api.java.functions.KeySelector<Event, String>() {
                    @Override
                    public String getKey(Event e) throws Exception {
                        return e.getEventId();
                    }
                })
                .process(new DedupByEventIdFn(org.apache.flink.api.common.time.Time.hours(1)))
                .name("dedup-by-event-id");

        // 4) Window KPI (1m) with allowed lateness; too-late -> side output
        OutputTag<Event> tooLateTag = new OutputTag<>("too-late") {};

        SingleOutputStreamOperator<Metrics1m> metrics1m = deduped
                .keyBy(new org.apache.flink.api.java.functions.KeySelector<Event, String>() {
                    @Override
                    public String getKey(Event e) throws Exception {
                        return "all";
                    }
                })
                .window(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.minutes(1)))
                .allowedLateness(org.apache.flink.streaming.api.windowing.time.Time.minutes(allowedLatenessMinutes))
                .sideOutputLateData(tooLateTag)
                .aggregate(new MetricsAgg(), new MetricsWindowFn(runId))
                .name("metrics-1m");

        DataStream<Event> tooLate = metrics1m.getSideOutput(tooLateTag);

        // 5) DLQ events: parse errors + too-late
        DataStream<DlqEvent> tooLateDlq = tooLate.map(new org.apache.flink.api.common.functions.MapFunction<Event, DlqEvent>() {
            @Override
            public DlqEvent map(Event e) throws Exception {
                return new DlqEvent(
                        System.currentTimeMillis(),
                        "too_late",
                        e.getRawPayload(),
                        e.getEventId(),
                        e.getSource(),
                        e.getEventType()
                );
            }
        }).name("late-to-dlq");

        DataStream<DlqEvent> dlqAll = parseDlq.union(tooLateDlq);

        // 6) DLQ count 1m (event time = created_at)
        WatermarkStrategy<DlqEvent> dlqWm = WatermarkStrategy
                .<DlqEvent>forMonotonousTimestamps()
                .withTimestampAssigner(new SerializableTimestampAssigner<DlqEvent>() {
                    @Override
                    public long extractTimestamp(DlqEvent e, long ts) {
                        return e.getCreatedAtEpochMillis();
                    }
                });

        SingleOutputStreamOperator<DlqCount1m> dlqCount1m = dlqAll
                .assignTimestampsAndWatermarks(dlqWm)
                .keyBy(new org.apache.flink.api.java.functions.KeySelector<DlqEvent, String>() {
                    @Override
                    public String getKey(DlqEvent e) throws Exception {
                        return "all";
                    }
                })
                .window(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.minutes(1)))
                .aggregate(new DlqCountAgg(), new DlqCountWindowFn(runId))
                .name("dlq-count-1m");

        // 7) Alerts
        DataStream<AlertEvent> alertRevenueZero = metrics1m
                .keyBy(new org.apache.flink.api.java.functions.KeySelector<Metrics1m, String>() {
                    @Override
                    public String getKey(Metrics1m m) throws Exception {
                        return "all";
                    }
                })
                .process(new RevenueZeroAlertFn(3))
                .name("alert-revenue-zero");

        DataStream<AlertEvent> alertDlqSpike = dlqCount1m
                .keyBy(new org.apache.flink.api.java.functions.KeySelector<DlqCount1m, String>() {
                    @Override
                    public String getKey(DlqCount1m m) throws Exception {
                        return "all";
                    }
                })
                .process(new DlqSpikeAlertFn(dlqAlertThreshold))
                .name("alert-dlq-spike");

        DataStream<AlertEvent> alerts = alertRevenueZero.union(alertDlqSpike);

        // 8) Sinks
        // Metrics -> Kafka (compacted, key = window_start)
        metrics1m
                .map(new org.apache.flink.api.common.functions.MapFunction<Metrics1m, KeyedJson>() {
                    @Override
                    public KeyedJson map(Metrics1m m) throws Exception {
                        return new KeyedJson(TimeUtil.formatEpochMillis(m.getWindowStartEpochMillis()), metricsToJson(m));
                    }
                })
                .sinkTo(buildKafkaSink(bootstrap, TOPIC_METRICS_1M, "txn-metrics-1m"))
                .name("sink-metrics-1m");

        // DLQ count -> Kafka (compacted)
        dlqCount1m
                .map(new org.apache.flink.api.common.functions.MapFunction<DlqCount1m, KeyedJson>() {
                    @Override
                    public KeyedJson map(DlqCount1m m) throws Exception {
                        return new KeyedJson(TimeUtil.formatEpochMillis(m.getWindowStartEpochMillis()), dlqCountToJson(m));
                    }
                })
                .sinkTo(buildKafkaSink(bootstrap, TOPIC_DLQ_1M, "txn-dlq-1m"))
                .name("sink-dlq-1m");

        // DLQ events -> Kafka
        dlqAll
                .map(new org.apache.flink.api.common.functions.MapFunction<DlqEvent, KeyedJson>() {
                    @Override
                    public KeyedJson map(DlqEvent e) throws Exception {
                        return new KeyedJson(e.getEventId() == null ? "" : e.getEventId(), dlqEventToJson(e));
                    }
                })
                .sinkTo(buildKafkaSink(bootstrap, TOPIC_DLQ_EVENTS, "txn-dlq-events"))
                .name("sink-dlq-events");

        // Alerts -> Kafka
        alerts
                .map(new org.apache.flink.api.common.functions.MapFunction<AlertEvent, KeyedJson>() {
                    @Override
                    public KeyedJson map(AlertEvent a) throws Exception {
                        return new KeyedJson(a.getAlertId(), alertToJson(a));
                    }
                })
                .sinkTo(buildKafkaSink(bootstrap, TOPIC_ALERTS, "txn-alerts"))
                .name("sink-alerts");

        env.execute("streaming-e2e-demo");
    }

    private static KafkaSink<KeyedJson> buildKafkaSink(String bootstrap, String topic, String transactionalPrefix) {
        SerializationSchema<KeyedJson> keySer = new SerializationSchema<KeyedJson>() {
            @Override
            public byte[] serialize(KeyedJson e) {
                if (e == null || e.getKey() == null) return null;
                return e.getKey().getBytes(StandardCharsets.UTF_8);
            }
        };
        SerializationSchema<KeyedJson> valSer = new SerializationSchema<KeyedJson>() {
            @Override
            public byte[] serialize(KeyedJson e) {
                if (e == null || e.getValue() == null) return null;
                return e.getValue().getBytes(StandardCharsets.UTF_8);
            }
        };

        return KafkaSink.<KeyedJson>builder()
                .setBootstrapServers(bootstrap)
                .setDeliverGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(topic)
                                .setKeySerializationSchema(keySer)
                                .setValueSerializationSchema(valSer)
                                .build()
                )
                .setTransactionalIdPrefix(transactionalPrefix)
                .build();
    }

    private static String metricsToJson(Metrics1m m) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("window_start", TimeUtil.formatEpochMillis(m.getWindowStartEpochMillis()));
        row.put("window_end", TimeUtil.formatEpochMillis(m.getWindowEndEpochMillis()));
        row.put("page_view_cnt", m.getPageViewCnt());
        row.put("product_view_cnt", m.getProductViewCnt());
        row.put("add_to_cart_cnt", m.getAddToCartCnt());
        row.put("checkout_start_cnt", m.getCheckoutStartCnt());
        row.put("order_created_cnt", m.getOrderCreatedCnt());
        row.put("payment_succeeded_cnt", m.getPaymentSucceededCnt());
        row.put("revenue_sum", m.getRevenueSum());
        row.put("run_id", m.getRunId());
        row.put("updated_at", TimeUtil.formatEpochMillis(m.getUpdatedAtEpochMillis()));
        return JsonUtil.stringifyMap(row);
    }

    private static String dlqCountToJson(DlqCount1m m) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("window_start", TimeUtil.formatEpochMillis(m.getWindowStartEpochMillis()));
        row.put("window_end", TimeUtil.formatEpochMillis(m.getWindowEndEpochMillis()));
        row.put("dlq_count", m.getDlqCount());
        row.put("run_id", m.getRunId());
        row.put("updated_at", TimeUtil.formatEpochMillis(m.getUpdatedAtEpochMillis()));
        return JsonUtil.stringifyMap(row);
    }

    private static String dlqEventToJson(DlqEvent e) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("created_at", TimeUtil.formatEpochMillis(e.getCreatedAtEpochMillis()));
        row.put("reason", e.getReason());
        row.put("raw_payload", e.getRawPayload());
        row.put("event_id", e.getEventId());
        row.put("source", e.getSource());
        row.put("event_type", e.getEventType());
        return JsonUtil.stringifyMap(row);
    }

    private static String alertToJson(AlertEvent a) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("created_at", TimeUtil.formatEpochMillis(a.getCreatedAtEpochMillis()));
        row.put("alert_id", a.getAlertId());
        row.put("severity", a.getSeverity());
        row.put("title", a.getTitle());
        row.put("rule", a.getRule());
        row.put("window_start", TimeUtil.formatEpochMillis(a.getWindowStartEpochMillis()));
        row.put("window_end", TimeUtil.formatEpochMillis(a.getWindowEndEpochMillis()));
        row.put("value", a.getValue());
        row.put("context", a.getContext());
        return JsonUtil.stringifyMap(row);
    }
}
