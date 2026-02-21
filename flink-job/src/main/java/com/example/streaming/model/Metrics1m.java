package com.example.streaming.model;

public class Metrics1m {
    private long windowStartEpochMillis;
    private long windowEndEpochMillis;

    private long pageViewCnt;
    private long productViewCnt;
    private long addToCartCnt;
    private long checkoutStartCnt;

    private long orderCreatedCnt;
    private long paymentSucceededCnt;
    private double revenueSum;

    private String runId;
    private long updatedAtEpochMillis;

    public Metrics1m() {}

    public Metrics1m(long windowStartEpochMillis,
                     long windowEndEpochMillis,
                     long pageViewCnt,
                     long productViewCnt,
                     long addToCartCnt,
                     long checkoutStartCnt,
                     long orderCreatedCnt,
                     long paymentSucceededCnt,
                     double revenueSum,
                     String runId,
                     long updatedAtEpochMillis) {
        this.windowStartEpochMillis = windowStartEpochMillis;
        this.windowEndEpochMillis = windowEndEpochMillis;
        this.pageViewCnt = pageViewCnt;
        this.productViewCnt = productViewCnt;
        this.addToCartCnt = addToCartCnt;
        this.checkoutStartCnt = checkoutStartCnt;
        this.orderCreatedCnt = orderCreatedCnt;
        this.paymentSucceededCnt = paymentSucceededCnt;
        this.revenueSum = revenueSum;
        this.runId = runId;
        this.updatedAtEpochMillis = updatedAtEpochMillis;
    }

    public long getWindowStartEpochMillis() {
        return windowStartEpochMillis;
    }

    public long getWindowEndEpochMillis() {
        return windowEndEpochMillis;
    }

    public long getPageViewCnt() {
        return pageViewCnt;
    }

    public long getProductViewCnt() {
        return productViewCnt;
    }

    public long getAddToCartCnt() {
        return addToCartCnt;
    }

    public long getCheckoutStartCnt() {
        return checkoutStartCnt;
    }

    public long getOrderCreatedCnt() {
        return orderCreatedCnt;
    }

    public long getPaymentSucceededCnt() {
        return paymentSucceededCnt;
    }

    public double getRevenueSum() {
        return revenueSum;
    }

    public String getRunId() {
        return runId;
    }

    public long getUpdatedAtEpochMillis() {
        return updatedAtEpochMillis;
    }
}
