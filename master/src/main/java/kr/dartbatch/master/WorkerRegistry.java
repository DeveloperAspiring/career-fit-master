package kr.dartbatch.master;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import javax.sql.DataSource;

/** Installation identities are separate from task lease ownership. */
public final class WorkerRegistry {
    public enum Availability { AVAILABLE, SUSPECT, ISOLATED }

    public record Node(long id, UUID key, Availability availability, Instant heartbeat, Instant due) {
        boolean available(Instant now) {
            return availability == Availability.AVAILABLE && now.isBefore(due);
        }
    }

    private final WorkerStore store;
    private final WorkerAuth auth;
    private final Duration ttl;
    private final Duration grace;

    public WorkerRegistry(DataSource database, WorkerAuth auth, Duration ttl, Duration grace) {
        this(new JdbcWorkerStore(database), auth, ttl, grace);
    }

    WorkerRegistry(WorkerStore store, WorkerAuth auth, Duration ttl, Duration grace) {
        if (ttl.toNanos() < 1000 || grace.toNanos() < 1000
                || ttl.getNano() % 1000 != 0 || grace.getNano() % 1000 != 0) throw new IllegalArgumentException("INVALID_TIMING");
        this.store = store;
        this.auth = auth;
        this.ttl = ttl;
        this.grace = grace;
    }

    public Node register(UUID key, byte[] token) {
        auth.check(key, token);
        return store.atomic(() -> {
            store.ensurePrimary(key);
            var node = store.lockNode(key);
            if (node == null || node.availability() == Availability.ISOLATED) throw WorkerAuth.denied();
            Instant now = store.now();
            if (node.heartbeat() != null) return evaluate(node, now);
            return refresh(node, now, "REGISTERED");
        });
    }

    public Node heartbeat(UUID key, byte[] token, long workerId) {
        auth.check(key, token);
        return store.atomic(() -> {
            var node = store.lockNode(key);
            if (node == null || node.id() != workerId || node.availability() == Availability.ISOLATED)
                throw WorkerAuth.denied();
            Instant now = store.now();
            if (!now.isBefore(node.due().plus(grace))) return evaluate(node, now);
            if (now.isBefore(node.heartbeat())) throw new IllegalStateException("CLOCK_REGRESSION");
            return refresh(node, now, "HEARTBEAT");
        });
    }

    /** One short transaction per candidate. A racing heartbeat wins if committed before the lock. */
    public int scan(int limit) {
        if (limit <= 0 || limit > 1000) throw new IllegalArgumentException("INVALID_SCAN_LIMIT");
        int changed = 0;
        for (var key : store.dueNodes(limit, grace.toNanos() / 1000)) {
            boolean updated = store.atomic(() -> {
                var node = store.lockNode(key);
                return node != null && !node.equals(evaluate(node, store.now()));
            });
            if (updated) changed++;
        }
        return changed;
    }

    private Node evaluate(Node node, Instant now) {
        if (node.availability() == Availability.ISOLATED || now.isBefore(node.due())) return node;
        boolean expired = !now.isBefore(node.due().plus(grace));
        var state = expired ? Availability.ISOLATED : Availability.SUSPECT;
        if (state == node.availability()) return node;
        var next = new Node(node.id(), node.key(), state, node.heartbeat(), node.due());
        store.changeNode(node, next, now, expired ? "HEARTBEAT_EXPIRED" : "HEARTBEAT_MISSING");
        return next;
    }

    private Node refresh(Node node, Instant now, String reason) {
        var next = new Node(node.id(), node.key(), Availability.AVAILABLE, now, now.plus(ttl));
        if (!next.equals(node)) store.changeNode(node, next, now, reason);
        return next;
    }
}
