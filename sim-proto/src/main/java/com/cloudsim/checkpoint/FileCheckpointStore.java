package com.cloudsim.checkpoint;

import com.cloudsim.core.partition.PartitionSnapshot;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * POSIX/NIO atomic filesystem checkpoint store writing window-scoped files via
 * {@code .tmp} + atomic move and committing {@code global-marker-w<w>.json} last.
 */
public final class FileCheckpointStore implements CheckpointStore {

    private static final Pattern WINDOW_SUFFIX_PATTERN = Pattern.compile("-w(\\d+)\\.(ckpt|json)$");

    private final Path rootDir;

    public FileCheckpointStore(Path rootDir) {
        this.rootDir = Objects.requireNonNull(rootDir, "rootDir must not be null");
    }

    public Path rootDir() {
        return rootDir;
    }

    @Override
    public void saveWorkerSnapshot(
            String runId, int partitionId, long windowId, PartitionSnapshot snapshot)
            throws IOException {
        Path runDir = ensureRunDir(runId);
        Path target = runDir.resolve("worker-" + partitionId + "-w" + windowId + ".ckpt");
        Path tmp = runDir.resolve("worker-" + partitionId + "-w" + windowId + ".ckpt.tmp");
        try (OutputStream out = Files.newOutputStream(tmp)) {
            CheckpointCodec.writeWorkerSnapshot(out, snapshot);
        }
        atomicMove(tmp, target);
    }

    @Override
    public PartitionSnapshot loadWorkerSnapshot(String runId, int partitionId, long windowId)
            throws IOException {
        Path target = runDir(runId).resolve("worker-" + partitionId + "-w" + windowId + ".ckpt");
        try (InputStream in = Files.newInputStream(target)) {
            return CheckpointCodec.readWorkerSnapshot(in);
        }
    }

    @Override
    public void saveCoordinatorCheckpoint(
            String runId, long windowId, CoordinatorCheckpoint checkpoint) throws IOException {
        Path runDir = ensureRunDir(runId);
        Path target = runDir.resolve("coord-buffers-w" + windowId + ".ckpt");
        Path tmp = runDir.resolve("coord-buffers-w" + windowId + ".ckpt.tmp");
        try (OutputStream out = Files.newOutputStream(tmp)) {
            CheckpointCodec.writeCoordinatorCheckpoint(out, checkpoint);
        }
        atomicMove(tmp, target);
    }

    @Override
    public CoordinatorCheckpoint loadCoordinatorCheckpoint(String runId, long windowId)
            throws IOException {
        Path target = runDir(runId).resolve("coord-buffers-w" + windowId + ".ckpt");
        try (InputStream in = Files.newInputStream(target)) {
            return CheckpointCodec.readCoordinatorCheckpoint(in);
        }
    }

    @Override
    public void commitGlobalMarker(GlobalCheckpointMarker marker) throws IOException {
        Path runDir = ensureRunDir(marker.runId());
        Path target = runDir.resolve("global-marker-w" + marker.windowId() + ".json");
        Path tmp = runDir.resolve("global-marker-w" + marker.windowId() + ".json.tmp");
        Files.writeString(tmp, marker.toJson(), StandardCharsets.UTF_8);
        atomicMove(tmp, target);
    }

    @Override
    public Optional<GlobalCheckpointMarker> findLatestCommittedMarker(String runId)
            throws IOException {
        Path runDir = runDir(runId);
        if (!Files.isDirectory(runDir)) {
            return Optional.empty();
        }
        try (Stream<Path> files = Files.list(runDir)) {
            return files
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().startsWith("global-marker-w")
                            && p.getFileName().toString().endsWith(".json"))
                    .map(p -> {
                        try {
                            return GlobalCheckpointMarker.fromJson(
                                    Files.readString(p, StandardCharsets.UTF_8));
                        } catch (Exception ex) {
                            return null;
                        }
                    })
                    .filter(Objects::nonNull)
                    .max(Comparator.comparingLong(GlobalCheckpointMarker::windowId));
        }
    }

    @Override
    public void pruneOlderThan(String runId, long committedWindowId) throws IOException {
        Path runDir = runDir(runId);
        if (!Files.isDirectory(runDir)) {
            return;
        }
        try (Stream<Path> files = Files.list(runDir)) {
            for (Path p : files.toList()) {
                String name = p.getFileName().toString();
                if (name.endsWith(".tmp")) {
                    Files.deleteIfExists(p);
                    continue;
                }
                Matcher m = WINDOW_SUFFIX_PATTERN.matcher(name);
                if (m.find()) {
                    long w = Long.parseLong(m.group(1));
                    if (w < committedWindowId) {
                        Files.deleteIfExists(p);
                    }
                }
            }
        }
    }

    private Path runDir(String runId) {
        return rootDir.resolve(sanitizeRunId(runId));
    }

    private Path ensureRunDir(String runId) throws IOException {
        Path dir = runDir(runId);
        Files.createDirectories(dir);
        return dir;
    }

    private static String sanitizeRunId(String runId) {
        return runId.replaceAll("[^a-zA-Z0-9._-]", "_");
    }

    private static void atomicMove(Path tmp, Path target) throws IOException {
        try {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException ex) {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
