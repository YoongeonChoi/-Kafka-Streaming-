package com.example.streaming.functions;

import com.example.streaming.model.Metrics1m;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class MetricsWindowFn extends ProcessWindowFunction<MetricsAgg.Acc, Metrics1m, String, TimeWindow> {
    private final String runId;

    public MetricsWindowFn(String runId) {
        this.runId = runId;
    }

    @Override
    public void process(String key, Context context, Iterable<MetricsAgg.Acc> elements, Collector<Metrics1m> out) {
        MetricsAgg.Acc acc = elements.iterator().next();
        long windowStart = context.window().getStart();
        long windowEnd = context.window().getEnd();
        long updatedAt = System.currentTimeMillis();
        out.collect(new Metrics1m(
                windowStart,
                windowEnd,
                acc.pageViewCnt,
                acc.productViewCnt,
                acc.addToCartCnt,
                acc.checkoutStartCnt,
                acc.orderCreatedCnt,
                acc.paymentSucceededCnt,
                acc.revenueSum,
                runId,
                updatedAt
        ));
    }
}
