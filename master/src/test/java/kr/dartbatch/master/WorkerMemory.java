package kr.dartbatch.master;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.function.Supplier;

import kr.dartbatch.master.WorkerRegistry.Availability;
import kr.dartbatch.master.WorkerRegistry.Node;

/** Deterministic clock and transactional test double. */
class WorkerMemory implements WorkerStore {
    Instant time = Instant.parse("2026-12-22T00:00:00Z");
    final Map<UUID, Node> nodes = new LinkedHashMap<>();
    final List<String> events = new ArrayList<>();
    Runnable afterScan = () -> {};
    boolean failAudit;

    public synchronized <T> T atomic(Supplier<T> operation) {
        var snapshot = new LinkedHashMap<>(nodes);
        var offset = events.size();
        try {
            return operation.get();
        } catch (RuntimeException ex) {
            nodes.clear();
            nodes.putAll(snapshot);
            events.subList(offset, events.size()).clear();
            throw ex;
        }
    }

    public Instant now() { return time; }

    public void ensurePrimary(UUID key) {
        nodes.computeIfAbsent(key, k -> new Node(nodes.size() + 1, k, Availability.SUSPECT, null, time));
    }

    public Node lockNode(UUID key) { return nodes.get(key); }

    public synchronized List<UUID> dueNodes(int limit, long graceMicros) {
        var keys = nodes.values().stream().filter(n -> switch (n.availability()) {
            case AVAILABLE -> !time.isBefore(n.due());
            case SUSPECT -> !time.isBefore(n.due().plus(graceMicros, ChronoUnit.MICROS));
            case ISOLATED -> false;
        }).limit(limit).map(Node::key).toList();
        afterScan.run();
        return keys;
    }

    public void changeNode(Node before, Node after, Instant now, String reason) {
        if (!nodes.replace(before.key(), before, after)) throw new IllegalStateException("CONFLICT");
        if (before.availability() != after.availability()) {
            if (failAudit) throw new IllegalStateException("AUDIT_FAILURE");
            events.add(reason);
        }
    }
}
