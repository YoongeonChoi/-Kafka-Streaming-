package com.example.streaming.functions;

import com.example.streaming.model.Event;
import com.example.streaming.util.JsonUtil;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.api.common.functions.AggregateFunction;

public class MetricsAgg implements AggregateFunction<Event, MetricsAgg.Acc, MetricsAgg.Acc> {

    public static class Acc {
        public long pageViewCnt = 0;
        public long productViewCnt = 0;
        public long addToCartCnt = 0;
        public long checkoutStartCnt = 0;

        public long orderCreatedCnt = 0;
        public long paymentSucceededCnt = 0;
        public double revenueSum = 0.0;
    }

    @Override
    public Acc createAccumulator() {
        return new Acc();
    }

    @Override
    public Acc add(Event e, Acc acc) {
        String t = e.getEventType();
        if (t == null) {
            return acc;
        }
        switch (t) {
            case "page_view":
                acc.pageViewCnt++;
                break;
            case "product_view":
                acc.productViewCnt++;
                break;
            case "add_to_cart":
                acc.addToCartCnt++;
                break;
            case "checkout_start":
                acc.checkoutStartCnt++;
                break;
            case "order_created":
                acc.orderCreatedCnt++;
                break;
            case "payment_succeeded":
                acc.paymentSucceededCnt++;
                acc.revenueSum += extractAmount(e.getAttributes());
                break;
            default:
                // ignore
                break;
        }
        return acc;
    }

    @Override
    public Acc getResult(Acc acc) {
        return acc;
    }

    @Override
    public Acc merge(Acc a, Acc b) {
        Acc m = new Acc();
        m.pageViewCnt = a.pageViewCnt + b.pageViewCnt;
        m.productViewCnt = a.productViewCnt + b.productViewCnt;
        m.addToCartCnt = a.addToCartCnt + b.addToCartCnt;
        m.checkoutStartCnt = a.checkoutStartCnt + b.checkoutStartCnt;
        m.orderCreatedCnt = a.orderCreatedCnt + b.orderCreatedCnt;
        m.paymentSucceededCnt = a.paymentSucceededCnt + b.paymentSucceededCnt;
        m.revenueSum = a.revenueSum + b.revenueSum;
        return m;
    }

    private static double extractAmount(String attributesJson) {
        if (attributesJson == null || attributesJson.isBlank()) {
            return 0.0;
        }
        try {
            JsonNode n = JsonUtil.parse(attributesJson);
            return n.path("amount").asDouble(0.0);
        } catch (Exception ignored) {
            return 0.0;
        }
    }
}
