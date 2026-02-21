package com.example.streaming.util;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Timestamp utility for consistent interop between Flink -> Kafka -> ClickHouse.
 *
 * We standardize to UTC with format: yyyy-MM-dd HH:mm:ss.SSS
 */
public final class TimeUtil {
    public static final ZoneId UTC = ZoneOffset.UTC;
    public static final DateTimeFormatter CH_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private TimeUtil() {}

    public static String formatEpochMillis(long epochMillis) {
        return CH_FORMAT.format(LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), UTC));
    }

    public static long parseToEpochMillis(String s) {
        if (s == null || s.isBlank()) {
            throw new IllegalArgumentException("timestamp is blank");
        }
        final String trimmed = s.trim();
        // ISO-8601 (e.g. 2026-02-20T12:34:56.789Z)
        if (trimmed.contains("T")) {
            return Instant.parse(trimmed).toEpochMilli();
        }
        // ClickHouse-like format (yyyy-MM-dd HH:mm:ss.SSS)
        LocalDateTime ldt = LocalDateTime.parse(trimmed, CH_FORMAT);
        return ldt.toInstant(ZoneOffset.UTC).toEpochMilli();
    }
}
