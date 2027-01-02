package com.cloudsim.coordinator;

import com.cloudsim.core.engine.SimulationStats;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Redis-backed {@link RunQueueStore} persisting pending runs, active run leases,
 * recovery counts, and final simulation results across coordinator restarts.
 */
public final class RedisRunQueueStore implements RunQueueStore {

    private static final String KEY_PENDING = "sim:pending";
    private static final String KEY_ACTIVE = "sim:active";
    private static final String KEY_ALL_RUNS = "sim:runs";
    private static final String KEY_RUN_PREFIX = "sim:run:";

    private final JedisPool pool;

    public RedisRunQueueStore(String host, int port) {
        this(new JedisPool(Objects.requireNonNull(host, "host must not be null"), port));
    }

    public RedisRunQueueStore(JedisPool pool) {
        this.pool = Objects.requireNonNull(pool, "pool must not be null");
    }

    @Override
    public void enqueuePending(RunRequest request) {
        long now = System.currentTimeMillis();
        Map<String, String> fields = new HashMap<>();
        fields.put("request", RunCodec.encodeRunRequest(request));
        fields.put("status", RunStatus.PENDING.name());
        fields.put("recoveryAttempts", "0");
        fields.put("error", "");
        fields.put("stats", "");
        fields.put("updatedAt", Long.toString(now));

        try (Jedis j = pool.getResource()) {
            j.hset(runKey(request.runId()), fields);
            j.rpush(KEY_PENDING, request.runId());
            j.zadd(KEY_ALL_RUNS, (double) now, request.runId());
        }
    }

    @Override
    public Optional<RunRequest> peekPending() {
        try (Jedis j = pool.getResource()) {
            String runId = j.lindex(KEY_PENDING, 0);
            if (runId == null) {
                return Optional.empty();
            }
            String encoded = j.hget(runKey(runId), "request");
            return encoded == null ? Optional.empty() : Optional.of(RunCodec.decodeRunRequest(encoded));
        }
    }

    @Override
    public Optional<RunRequest> pollPending() {
        try (Jedis j = pool.getResource()) {
            String runId = j.lpop(KEY_PENDING);
            if (runId == null) {
                return Optional.empty();
            }
            String encoded = j.hget(runKey(runId), "request");
            return encoded == null ? Optional.empty() : Optional.of(RunCodec.decodeRunRequest(encoded));
        }
    }

    @Override
    public List<RunRequest> listPending() {
        try (Jedis j = pool.getResource()) {
            List<String> ids = j.lrange(KEY_PENDING, 0, -1);
            List<RunRequest> out = new ArrayList<>(ids.size());
            for (String runId : ids) {
                String encoded = j.hget(runKey(runId), "request");
                if (encoded != null && !encoded.isBlank()) {
                    out.add(RunCodec.decodeRunRequest(encoded));
                }
            }
            return out;
        }
    }

    @Override
    public void recordRejected(RunRequest request, String reason) {
        Map<String, String> fields = new HashMap<>();
        fields.put("request", RunCodec.encodeRunRequest(request));
        fields.put("status", RunStatus.REJECTED.name());
        fields.put("recoveryAttempts", "0");
        fields.put("error", reason == null ? "" : reason);
        fields.put("stats", "");
        long now = System.currentTimeMillis();
        fields.put("updatedAt", Long.toString(now));
        try (Jedis j = pool.getResource()) {
            j.hset(runKey(request.runId()), fields);
            j.zadd(KEY_ALL_RUNS, (double) now, request.runId());
        }
    }

    @Override
    public void updateStatus(
            String runId,
            RunStatus status,
            int recoveryAttempts,
            String errorMessage,
            SimulationStats result) {
        String key = runKey(runId);
        long now = System.currentTimeMillis();
        try (Jedis j = pool.getResource()) {
            Map<String, String> updates = new HashMap<>();
            updates.put("status", status.name());
            updates.put("recoveryAttempts", Integer.toString(recoveryAttempts));
            updates.put("error", errorMessage == null ? "" : errorMessage);
            if (result != null) {
                updates.put("stats", RunCodec.encodeStats(result));
            }
            updates.put("updatedAt", Long.toString(now));
            j.hset(key, updates);
            j.zadd(KEY_ALL_RUNS, (double) now, runId);

            if (status == RunStatus.RUNNING || status == RunStatus.RECOVERING) {
                j.sadd(KEY_ACTIVE, runId);
            } else {
                j.srem(KEY_ACTIVE, runId);
            }
        }
    }

    @Override
    public Optional<RunRecord> findRun(String runId) {
        try (Jedis j = pool.getResource()) {
            return readRecord(j, runId);
        }
    }

    @Override
    public List<RunRecord> listAllRuns() {
        try (Jedis j = pool.getResource()) {
            List<String> ids = j.zrevrange(KEY_ALL_RUNS, 0, 99);
            List<RunRecord> result = new ArrayList<>(ids.size());
            for (String id : ids) {
                readRecord(j, id).ifPresent(result::add);
            }
            return result;
        }
    }

    @Override
    public List<RunRecord> listIncompleteActiveRuns() {
        try (Jedis j = pool.getResource()) {
            Set<String> activeIds = j.smembers(KEY_ACTIVE);
            List<RunRecord> result = new ArrayList<>();
            for (String id : activeIds) {
                readRecord(j, id).ifPresent(result::add);
            }
            return result;
        }
    }

    @Override
    public int pendingRunCount() {
        try (Jedis j = pool.getResource()) {
            long len = j.llen(KEY_PENDING);
            return (int) Math.min(Integer.MAX_VALUE, len);
        }
    }

    @Override
    public int pendingWorkersNeeded() {
        int sum = 0;
        for (RunRequest req : listPending()) {
            sum += req.config().workerCount();
        }
        return sum;
    }

    @Override
    public void close() {
        pool.close();
    }

    private static Optional<RunRecord> readRecord(Jedis j, String runId) {
        Map<String, String> fields = j.hgetAll(runKey(runId));
        if (fields == null || fields.isEmpty() || !fields.containsKey("request")) {
            return Optional.empty();
        }
        RunRequest req = RunCodec.decodeRunRequest(fields.get("request"));
        RunStatus status = RunStatus.valueOf(fields.getOrDefault("status", RunStatus.PENDING.name()));
        int attempts = Integer.parseInt(fields.getOrDefault("recoveryAttempts", "0"));
        String err = fields.getOrDefault("error", "");
        String statsB64 = fields.getOrDefault("stats", "");
        long updatedAt = Long.parseLong(fields.getOrDefault("updatedAt", "0"));
        return Optional.of(new RunRecord(
                req,
                status,
                attempts,
                err.isEmpty() ? null : err,
                RunCodec.decodeStats(statsB64),
                updatedAt));
    }

    private static String runKey(String runId) {
        return KEY_RUN_PREFIX + runId;
    }
}
