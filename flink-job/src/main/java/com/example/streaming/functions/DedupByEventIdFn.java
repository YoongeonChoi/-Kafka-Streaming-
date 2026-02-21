package com.example.streaming.functions;

import com.example.streaming.model.Event;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class DedupByEventIdFn extends KeyedProcessFunction<String, Event, Event> {
    private final Time ttl;
    private transient ValueState<Boolean> seen;

    public DedupByEventIdFn(Time ttl) {
        this.ttl = ttl;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) {
        StateTtlConfig ttlConfig = StateTtlConfig
                .newBuilder(ttl)
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        ValueStateDescriptor<Boolean> desc = new ValueStateDescriptor<>("seen", Boolean.class);
        desc.enableTimeToLive(ttlConfig);
        seen = getRuntimeContext().getState(desc);
    }

    @Override
    public void processElement(Event value, Context ctx, Collector<Event> out) throws Exception {
        Boolean already = seen.value();
        if (already == null) {
            seen.update(Boolean.TRUE);
            out.collect(value);
        } else {
            // duplicate -> drop
        }
    }
}
