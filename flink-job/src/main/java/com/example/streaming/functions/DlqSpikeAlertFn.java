package com.example.streaming.functions;

import com.example.streaming.model.AlertEvent;
import com.example.streaming.model.DlqCount1m;
import com.example.streaming.util.JsonUtil;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.HashMap;
import java.util.Map;

public class DlqSpikeAlertFn extends KeyedProcessFunction<String, DlqCount1m, AlertEvent> {
    private final long threshold;

    public DlqSpikeAlertFn(long threshold) {
        this.threshold = threshold;
    }

    @Override
    public void processElement(DlqCount1m m, Context ctx, Collector<AlertEvent> out) {
        if (m.getDlqCount() < threshold) {
            return;
        }
        long now = System.currentTimeMillis();
        Map<String, Object> context = new HashMap<>();
        context.put("dlq_count", m.getDlqCount());
        context.put("run_id", m.getRunId());

        out.collect(new AlertEvent(
                now,
                "dlq_spike_" + m.getWindowStartEpochMillis(),
                "critical",
                "DLQ spike: " + m.getDlqCount() + " errors/min",
                "dlq_spike",
                m.getWindowStartEpochMillis(),
                m.getWindowEndEpochMillis(),
                (double) m.getDlqCount(),
                JsonUtil.stringifyMap(context)
        ));
    }
}
