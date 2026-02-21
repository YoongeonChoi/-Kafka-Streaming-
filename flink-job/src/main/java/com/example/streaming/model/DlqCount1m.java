package com.example.streaming.model;

public class DlqCount1m {
    private long windowStartEpochMillis;
    private long windowEndEpochMillis;
    private long dlqCount;
    private String runId;
    private long updatedAtEpochMillis;

    public DlqCount1m() {}

    public DlqCount1m(long windowStartEpochMillis, long windowEndEpochMillis, long dlqCount, String runId, long updatedAtEpochMillis) {
        this.windowStartEpochMillis = windowStartEpochMillis;
        this.windowEndEpochMillis = windowEndEpochMillis;
        this.dlqCount = dlqCount;
        this.runId = runId;
        this.updatedAtEpochMillis = updatedAtEpochMillis;
    }

    public long getWindowStartEpochMillis() {
        return windowStartEpochMillis;
    }

    public long getWindowEndEpochMillis() {
        return windowEndEpochMillis;
    }

    public long getDlqCount() {
        return dlqCount;
    }

    public String getRunId() {
        return runId;
    }

    public long getUpdatedAtEpochMillis() {
        return updatedAtEpochMillis;
    }
}
