package com.example.streaming.model;

public class DlqEvent {
    private long createdAtEpochMillis;
    private String reason;
    private String rawPayload;
    private String eventId;
    private String source;
    private String eventType;

    public DlqEvent() {}

    public DlqEvent(long createdAtEpochMillis, String reason, String rawPayload, String eventId, String source, String eventType) {
        this.createdAtEpochMillis = createdAtEpochMillis;
        this.reason = reason;
        this.rawPayload = rawPayload;
        this.eventId = eventId;
        this.source = source;
        this.eventType = eventType;
    }

    public long getCreatedAtEpochMillis() {
        return createdAtEpochMillis;
    }

    public String getReason() {
        return reason;
    }

    public String getRawPayload() {
        return rawPayload;
    }

    public String getEventId() {
        return eventId;
    }

    public String getSource() {
        return source;
    }

    public String getEventType() {
        return eventType;
    }
}
