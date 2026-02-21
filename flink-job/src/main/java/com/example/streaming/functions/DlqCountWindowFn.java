package com.example.streaming.functions;

import com.example.streaming.model.DlqCount1m;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class DlqCountWindowFn extends ProcessWindowFunction<Long, DlqCount1m, String, TimeWindow> {
    private final String runId;

    public DlqCountWindowFn(String runId) {
        this.runId = runId;
    }

    @Override
    public void process(String key, Context context, Iterable<Long> elements, Collector<DlqCount1m> out) {
        long count = elements.iterator().next();
        long windowStart = context.window().getStart();
        long windowEnd = context.window().getEnd();
        long updatedAt = System.currentTimeMillis();
        out.collect(new DlqCount1m(windowStart, windowEnd, count, runId, updatedAt));
    }
}
