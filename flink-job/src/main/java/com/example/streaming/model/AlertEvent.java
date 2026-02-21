package com.example.streaming.model;

public class AlertEvent {
    private long createdAtEpochMillis;
    private String alertId;
    private String severity;
    private String title;
    private String rule;
    private long windowStartEpochMillis;
    private long windowEndEpochMillis;
    private double value;
    private String context; // JSON string

    public AlertEvent() {}

    public AlertEvent(long createdAtEpochMillis,
                      String alertId,
                      String severity,
                      String title,
                      String rule,
                      long windowStartEpochMillis,
                      long windowEndEpochMillis,
                      double value,
                      String context) {
        this.createdAtEpochMillis = createdAtEpochMillis;
        this.alertId = alertId;
        this.severity = severity;
        this.title = title;
        this.rule = rule;
        this.windowStartEpochMillis = windowStartEpochMillis;
        this.windowEndEpochMillis = windowEndEpochMillis;
        this.value = value;
        this.context = context;
    }

    public long getCreatedAtEpochMillis() {
        return createdAtEpochMillis;
    }

    public String getAlertId() {
        return alertId;
    }

    public String getSeverity() {
        return severity;
    }

    public String getTitle() {
        return title;
    }

    public String getRule() {
        return rule;
    }

    public long getWindowStartEpochMillis() {
        return windowStartEpochMillis;
    }

    public long getWindowEndEpochMillis() {
        return windowEndEpochMillis;
    }

    public double getValue() {
        return value;
    }

    public String getContext() {
        return context;
    }
}
