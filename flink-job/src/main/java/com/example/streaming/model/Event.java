package com.example.streaming.model;

public class Event {
    private int schemaVersion;
    private String source;
    private String eventId;
    private long eventTimeEpochMillis;
    private long ingestTimeEpochMillis;
    private String userId;
    private String sessionId;
    private String eventType;
    private String attributes; // JSON string
    private String rawPayload; // original JSON for DLQ/debug

    public Event() {}

    public Event(int schemaVersion,
                 String source,
                 String eventId,
                 long eventTimeEpochMillis,
                 long ingestTimeEpochMillis,
                 String userId,
                 String sessionId,
                 String eventType,
                 String attributes,
                 String rawPayload) {
        this.schemaVersion = schemaVersion;
        this.source = source;
        this.eventId = eventId;
        this.eventTimeEpochMillis = eventTimeEpochMillis;
        this.ingestTimeEpochMillis = ingestTimeEpochMillis;
        this.userId = userId;
        this.sessionId = sessionId;
        this.eventType = eventType;
        this.attributes = attributes;
        this.rawPayload = rawPayload;
    }

    public int getSchemaVersion() {
        return schemaVersion;
    }

    public String getSource() {
        return source;
    }

    public String getEventId() {
        return eventId;
    }

    public long getEventTimeEpochMillis() {
        return eventTimeEpochMillis;
    }

    public long getIngestTimeEpochMillis() {
        return ingestTimeEpochMillis;
    }

    public String getUserId() {
        return userId;
    }

    public String getSessionId() {
        return sessionId;
    }

    public String getEventType() {
        return eventType;
    }

    public String getAttributes() {
        return attributes;
    }

    public String getRawPayload() {
        return rawPayload;
    }
}
