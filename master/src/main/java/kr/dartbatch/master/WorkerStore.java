package kr.dartbatch.master;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

interface WorkerStore {
    <T> T atomic(Supplier<T> operation);
    Instant now();
    void ensurePrimary(UUID key);
    WorkerRegistry.Node lockNode(UUID key);
    List<UUID> dueNodes(int limit, long graceMicros);
    void changeNode(WorkerRegistry.Node before, WorkerRegistry.Node after, Instant now, String reason);
}
