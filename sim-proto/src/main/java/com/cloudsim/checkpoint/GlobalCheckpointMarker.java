package com.cloudsim.checkpoint;

import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Global commit marker written atomically last after all worker and coordinator snapshots
 * for {@code windowId} have landed.
 */
public record GlobalCheckpointMarker(
        String runId,
        long windowId,
        long attemptId,
        int workerCount,
        long committedAtEpochMs
) {

    private static final Pattern RUN_ID_PATTERN = Pattern.compile("\"runId\"\\s*:\\s*\"([^\"]*)\"");
    private static final Pattern WINDOW_ID_PATTERN = Pattern.compile("\"windowId\"\\s*:\\s*(-?\\d+)");
    private static final Pattern ATTEMPT_ID_PATTERN = Pattern.compile("\"attemptId\"\\s*:\\s*(-?\\d+)");
    private static final Pattern WORKER_COUNT_PATTERN = Pattern.compile("\"workerCount\"\\s*:\\s*(\\d+)");
    private static final Pattern COMMITTED_AT_PATTERN = Pattern.compile("\"committedAtEpochMs\"\\s*:\\s*(-?\\d+)");

    public GlobalCheckpointMarker {
        Objects.requireNonNull(runId, "runId must not be null");
    }

    public String toJson() {
        return String.format(
                "{\"runId\":\"%s\",\"windowId\":%d,\"attemptId\":%d,\"workerCount\":%d,\"committedAtEpochMs\":%d}%n",
                escapeJson(runId), windowId, attemptId, workerCount, committedAtEpochMs);
    }

    public static GlobalCheckpointMarker fromJson(String json) {
        String runId = matchString(RUN_ID_PATTERN, json, "runId");
        long windowId = matchLong(WINDOW_ID_PATTERN, json, "windowId");
        long attemptId = matchLong(ATTEMPT_ID_PATTERN, json, "attemptId");
        int workerCount = (int) matchLong(WORKER_COUNT_PATTERN, json, "workerCount");
        long committedAt = matchLong(COMMITTED_AT_PATTERN, json, "committedAtEpochMs");
        return new GlobalCheckpointMarker(runId, windowId, attemptId, workerCount, committedAt);
    }

    private static String escapeJson(String val) {
        return val.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String matchString(Pattern p, String json, String field) {
        Matcher m = p.matcher(json);
        if (!m.find()) {
            throw new IllegalArgumentException("Missing marker field: " + field);
        }
        return m.group(1);
    }

    private static long matchLong(Pattern p, String json, String field) {
        Matcher m = p.matcher(json);
        if (!m.find()) {
            throw new IllegalArgumentException("Missing marker field: " + field);
        }
        return Long.parseLong(m.group(1));
    }
}
