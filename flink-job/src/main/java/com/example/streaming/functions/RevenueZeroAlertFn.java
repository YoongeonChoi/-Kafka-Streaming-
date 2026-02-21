package com.example.streaming.functions;

import com.example.streaming.model.AlertEvent;
import com.example.streaming.model.Metrics1m;
import com.example.streaming.util.JsonUtil;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.HashMap;
import java.util.Map;

public class RevenueZeroAlertFn extends KeyedProcessFunction<String, Metrics1m, AlertEvent> {
    private final int thresholdConsecutive;
    private transient ValueState<Long> lastWindowStart;
    private transient ValueState<Integer> consecutiveZero;

    public RevenueZeroAlertFn(int thresholdConsecutive) {
        this.thresholdConsecutive = thresholdConsecutive;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) {
        lastWindowStart = getRuntimeContext().getState(new ValueStateDescriptor<>("last_ws", Long.class));
        consecutiveZero = getRuntimeContext().getState(new ValueStateDescriptor<>("consec_zero", Integer.class));
    }

    @Override
    public void processElement(Metrics1m m, Context ctx, Collector<AlertEvent> out) throws Exception {
        long ws = m.getWindowStartEpochMillis();
        Long last = lastWindowStart.value();
        if (last != null && ws <= last) {
            // out-of-order update -> ignore for consecutive logic
            return;
        }

        int c = consecutiveZero.value() == null ? 0 : consecutiveZero.value();
        boolean isZero = m.getRevenueSum() == 0.0 && m.getPaymentSucceededCnt() == 0;

        if (isZero) {
            c += 1;
        } else {
            c = 0;
        }

        lastWindowStart.update(ws);
        consecutiveZero.update(c);

        if (c >= thresholdConsecutive) {
            long now = System.currentTimeMillis();
            Map<String, Object> context = new HashMap<>();
            context.put("consecutive", c);
            context.put("revenue_sum", m.getRevenueSum());
            context.put("payment_succeeded_cnt", m.getPaymentSucceededCnt());
            context.put("checkout_start_cnt", m.getCheckoutStartCnt());
            context.put("run_id", m.getRunId());

            out.collect(new AlertEvent(
                    now,
                    "revenue_zero_" + ws,
                    "warning",
                    "Revenue is zero for " + c + " consecutive minutes",
                    "revenue_zero_consecutive",
                    m.getWindowStartEpochMillis(),
                    m.getWindowEndEpochMillis(),
                    (double) c,
                    JsonUtil.stringifyMap(context)
            ));
        }
    }
}
