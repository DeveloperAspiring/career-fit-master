package kr.dartbatch.master;

import java.sql.Connection;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;
import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;

import static kr.dartbatch.master.WorkerRegistry.Availability.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerRegistryTest {
    private final WorkerMemory store = new WorkerMemory();
    private final UUID key = UUID.randomUUID();
    private final byte[] token = new byte[32];
    private final String fingerprint = HexFormat.of().formatHex(WorkerAuth.digest(token));
    private final WorkerAuth auth = new WorkerAuth(Map.of(key, fingerprint));
    private final WorkerRegistry registry = registry();

    private WorkerRegistry registry() {
        return new WorkerRegistry(store, auth, Duration.ofSeconds(5), Duration.ofSeconds(10));
    }

    @Test
    void refusesUnknownInstallationAndDoesNotRecordSecrets() {
        byte[] wrong = new byte[32];
        Arrays.fill(wrong, (byte) 55);
        assertThatThrownBy(() -> registry.register(key, wrong)).hasMessage("WORKER_DENIED");
        assertThatThrownBy(() -> registry.register(UUID.randomUUID(), token)).hasMessage("WORKER_DENIED");
        assertThatThrownBy(() -> new WorkerAuth(Map.of(key, fingerprint, UUID.randomUUID(), fingerprint)))
                .hasMessage("REUSED_CREDENTIAL");
        assertThat(store.nodes).isEmpty();
        assertThat(store.events).isEmpty();
    }

    @Test
    void concurrentRegistrationAllocatesOneStableIdentity() throws Exception {
        try (var pool = Executors.newFixedThreadPool(2)) {
            var first = pool.submit(() -> registry.register(key, token));
            var second = pool.submit(() -> registry().register(key, token));
            assertThat(first.get()).isEqualTo(second.get());
            store.time = store.time.plusSeconds(3);
            assertThat(registry().register(key, token)).isEqualTo(first.get());
            assertThat(store.events).containsExactly("REGISTERED");
        }
    }

    @Test
    void exactDeadlinesRecoveryAndIsolation() {
        var node = registry.register(key, token);
        assertThatThrownBy(() -> registry.heartbeat(key, token, 9)).hasMessage("WORKER_DENIED");
        store.time = node.due();
        assertThat(registry.scan(2)).isOne();
        assertThat(store.nodes.get(key).availability()).isEqualTo(SUSPECT);
        var healthy = registry.heartbeat(key, token, node.id());
        assertThat(healthy.availability()).isEqualTo(AVAILABLE);
        store.time = healthy.due().plusSeconds(10);
        assertThat(registry.scan(2)).isOne();
        assertThat(store.nodes.get(key).availability()).isEqualTo(ISOLATED);
        assertThatThrownBy(() -> registry.heartbeat(key, token, node.id())).hasMessage("WORKER_DENIED");
        assertThatThrownBy(() -> registry.register(key, token)).hasMessage("WORKER_DENIED");
        assertThat(registry.scan(2)).isZero();
    }

    @Test
    void racingHeartbeatWinsBeforeCandidateLock() {
        var node = registry.register(key, token);
        store.time = node.due();
        store.afterScan = () -> registry.heartbeat(key, token, node.id());
        assertThat(registry.scan(1)).isZero();
        assertThat(store.nodes.get(key).available(store.time)).isTrue();
    }

    @Test
    void auditFailureRollsBackRegistration() {
        store.failAudit = true;
        assertThatThrownBy(() -> registry.register(key, token)).hasMessage("AUDIT_FAILURE");
        assertThat(store.nodes).isEmpty();
    }

    @Test
    void jdbcRollsBackBeforeRetryAndCommitsOnlyOnSuccess() throws Exception {
        var db = mock(DataSource.class);
        var first = mock(Connection.class);
        var second = mock(Connection.class);
        when(db.getConnection()).thenReturn(first, second);
        var jdbc = new JdbcWorkerStore(db);
        var counter = new java.util.concurrent.atomic.AtomicInteger();
        int value = jdbc.atomic(() -> {
            if (counter.incrementAndGet() == 1) throw new CannotAcquireLockException("simulated lock",
                    new java.sql.SQLException("wait", "HY000", 1205));
            return 42;
        });
        assertThat(value).isEqualTo(42);
        var order = inOrder(first, second);
        order.verify(first).rollback();
        order.verify(second).commit();
        verify(first, never()).commit();
    }
}
