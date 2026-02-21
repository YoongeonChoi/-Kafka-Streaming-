package com.example.streaming.functions;

import com.example.streaming.model.DlqEvent;
import com.example.streaming.model.Event;
import com.example.streaming.util.JsonUtil;
import com.example.streaming.util.TimeUtil;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class ParseAndValidateFn extends ProcessFunction<String, Event> {
    private final OutputTag<DlqEvent> dlqTag;

    public ParseAndValidateFn(OutputTag<DlqEvent> dlqTag) {
        this.dlqTag = dlqTag;
    }

    @Override
    public void processElement(String rawJson, Context ctx, Collector<Event> out) {
        final long now = System.currentTimeMillis();
        try {
            JsonNode root = JsonUtil.parse(rawJson);

            int schemaVersion = root.path("schema_version").asInt(-1);
            if (schemaVersion != 1) {
                emitDlq(ctx, now, "unsupported_schema_version", rawJson, root);
                return;
            }

            String source = textOrNull(root, "source");
            String eventId = textOrNull(root, "event_id");
            String eventTimeStr = textOrNull(root, "event_time");
            String ingestTimeStr = textOrNull(root, "ingest_time");
            String userId = textOrNull(root, "user_id");
            String sessionId = textOrNull(root, "session_id");
            String eventType = textOrNull(root, "event_type");

            if (isBlank(source) || isBlank(eventId) || isBlank(eventTimeStr) || isBlank(userId) || isBlank(sessionId) || isBlank(eventType)) {
                emitDlq(ctx, now, "missing_required_field", rawJson, root);
                return;
            }

            long eventTimeEpochMillis;
            long ingestTimeEpochMillis;
            try {
                eventTimeEpochMillis = TimeUtil.parseToEpochMillis(eventTimeStr);
            } catch (Exception e) {
                emitDlq(ctx, now, "bad_event_time", rawJson, root);
                return;
            }

            if (isBlank(ingestTimeStr)) {
                ingestTimeEpochMillis = now;
            } else {
                try {
                    ingestTimeEpochMillis = TimeUtil.parseToEpochMillis(ingestTimeStr);
                } catch (Exception e) {
                    // ingest_time는 덜 중요하므로 now로 보정
                    ingestTimeEpochMillis = now;
                }
            }

            String attributes;
            JsonNode attrNode = root.get("attributes");
            if (attrNode == null || attrNode.isNull()) {
                attributes = "{}";
            } else if (attrNode.isTextual()) {
                attributes = attrNode.asText();
            } else {
                // object/array -> string으로 안전하게 변환
                attributes = attrNode.toString();
            }

            out.collect(new Event(
                    schemaVersion,
                    source,
                    eventId,
                    eventTimeEpochMillis,
                    ingestTimeEpochMillis,
                    userId,
                    sessionId,
                    eventType,
                    attributes,
                    rawJson
            ));
        } catch (Exception e) {
            // JSON 파싱 실패 포함
            DlqEvent dlq = new DlqEvent(now, "parse_error", rawJson, "", "", "");
            ctx.output(dlqTag, dlq);
        }
    }

    private void emitDlq(Context ctx, long now, String reason, String rawJson, JsonNode root) {
        String eventId = textOrNull(root, "event_id");
        String source = textOrNull(root, "source");
        String eventType = textOrNull(root, "event_type");
        DlqEvent dlq = new DlqEvent(now, reason, rawJson, nvl(eventId), nvl(source), nvl(eventType));
        ctx.output(dlqTag, dlq);
    }

    private static String textOrNull(JsonNode root, String field) {
        JsonNode n = root.get(field);
        if (n == null || n.isNull()) {
            return null;
        }
        if (n.isTextual()) {
            return n.asText();
        }
        // 숫자 등도 문자열로 받게
        return n.asText(null);
    }

    private static boolean isBlank(String s) {
        return s == null || s.trim().isEmpty();
    }

    private static String nvl(String s) {
        return s == null ? "" : s;
    }
}
