package com.example.streaming.functions;

import com.example.streaming.model.DlqEvent;
import org.apache.flink.api.common.functions.AggregateFunction;

public class DlqCountAgg implements AggregateFunction<DlqEvent, Long, Long> {
    @Override
    public Long createAccumulator() {
        return 0L;
    }

    @Override
    public Long add(DlqEvent value, Long acc) {
        return acc + 1L;
    }

    @Override
    public Long getResult(Long acc) {
        return acc;
    }

    @Override
    public Long merge(Long a, Long b) {
        return a + b;
    }
}
