package kr.dartbatch.master;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import javax.sql.DataSource;
import kr.dartbatch.common.PrimaryMessage.Stage;

import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import kr.dartbatch.master.WorkerRegistry.Availability;
import kr.dartbatch.master.WorkerRegistry.Node;

class JdbcWorkerStore implements WorkerStore {
    final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;

    final Stage stage;
    JdbcWorkerStore(DataSource source) { this(source,Stage.PRIMARY); }
    JdbcWorkerStore(DataSource source, Stage stage) {
        this.stage = java.util.Objects.requireNonNull(stage);
        jdbc = new JdbcTemplate(source);
        transaction = new TransactionTemplate(new DataSourceTransactionManager(source));
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    @Override
    public <T> T atomic(Supplier<T> operation) {
        for (int attempt = 1; ; attempt++) {
            try {
                return transaction.execute(status -> operation.get());
            } catch (DataAccessException contention) {
                // Only retry known lock failures after rollback. Never blindly retry an ambiguous COMMIT.
                if (attempt >= 3 || !(contention.getMostSpecificCause() instanceof java.sql.SQLException cause)
                        || (cause.getErrorCode() != 1205 && cause.getErrorCode() != 1213)) throw contention;
                try {
                    Thread.sleep(20L * attempt);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("INTERRUPTED");
                }
            }
        }
    }

    static LocalDateTime utc(Instant time) {
        return time == null ? null : LocalDateTime.ofInstant(time, ZoneOffset.UTC);
    }

    static Instant instant(LocalDateTime time) {
        return time == null ? null : time.toInstant(ZoneOffset.UTC);
    }

    @Override
    public Instant now() {
        return instant(jdbc.queryForObject("SELECT UTC_TIMESTAMP(6)", LocalDateTime.class));
    }

    @Override
    public void ensurePrimary(UUID key) {
        jdbc.update("""
                INSERT INTO dart_worker_node (stage,node_key,availability,heartbeat_due_at,changed_at)
                VALUES ('%1$s',?,'SUSPECT',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                ON DUPLICATE KEY UPDATE node_key=node_key
                """.formatted(stage), key.toString());
    }

    @Override
    public Node lockNode(UUID key) {
        return jdbc.query("""
                SELECT id,availability,heartbeat_at,heartbeat_due_at FROM dart_worker_node
                WHERE node_key=? AND stage='%1$s' FOR UPDATE
                """.formatted(stage), (rs, row) -> new Node(rs.getLong("id"), key,
                Availability.valueOf(rs.getString("availability")),
                instant(rs.getObject("heartbeat_at", LocalDateTime.class)),
                instant(rs.getObject("heartbeat_due_at", LocalDateTime.class))), key.toString())
                .stream().findFirst().orElse(null);
    }

    @Override
    public List<UUID> dueNodes(int limit, long graceMicros) {
        return jdbc.query("""
                SELECT node_key FROM dart_worker_node WHERE stage='%1$s'
                AND ((availability='AVAILABLE' AND heartbeat_due_at<=UTC_TIMESTAMP(6))
                  OR (availability='SUSPECT' AND TIMESTAMPADD(MICROSECOND,?,heartbeat_due_at)<=UTC_TIMESTAMP(6)))
                ORDER BY heartbeat_due_at,id LIMIT ?
                """.formatted(stage), (rs, row) -> UUID.fromString(rs.getString(1)), graceMicros, limit);
    }

    static void one(int count) {
        if (count != 1) throw new IllegalStateException("STATE_CONFLICT");
    }

    @Override
    public void changeNode(Node before, Node after, Instant now, String reason) {
        one(jdbc.update("""
                UPDATE dart_worker_node SET availability=?,heartbeat_at=?,heartbeat_due_at=?,reason_code=?,changed_at=?
                WHERE id=? AND stage='%1$s' AND availability=?
                """.formatted(stage), after.availability().name(), utc(after.heartbeat()), utc(after.due()), reason, utc(now),
                before.id(), before.availability().name()));
        if (before.availability() != after.availability()) {
            one(jdbc.update("""
                    INSERT INTO dart_recovery_event
                    (worker_id,event_type,actor_type,actor_id,recorded_at,reason_code,before_state,after_state)
                    VALUES (?,'WORKER_STATE','MASTER','registry',?,?,?,?)
                    """, after.id(), utc(now), reason, before.availability().name(), after.availability().name()));
        }
    }
}
