package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.PrimaryDispatcher.*;

import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.*;

class PrimaryDispatcherTest {
    final DispatchMemory db = new DispatchMemory();
    final UUID key = UUID.randomUUID(), other = UUID.randomUUID(), manifest = UUID.randomUUID();
    final byte[] token = new byte[32], second = new byte[32];
    final WorkerAuth auth;
    final WorkerRegistry registry;
    final PrimaryDispatcher dispatcher;
    final Timing timing = new Timing(ofSeconds(3),ofSeconds(8),ofSeconds(5),
            ofSeconds(12),ofSeconds(2),ofSeconds(16));

    PrimaryDispatcherTest() {
        second[0] = 5;
        auth = new WorkerAuth(Map.of(key, hash(token), other, hash(second)));
        registry = new WorkerRegistry(db, auth, ofSeconds(20), ofSeconds(5));
        registry.register(key, token);
        registry.register(other, second);
        dispatcher = restart();
        db.source = source(1, null);
    }

    private static String hash(byte[] secret) { return HexFormat.of().formatHex(WorkerAuth.digest(secret)); }
    private PrimaryDispatcher restart() { return new PrimaryDispatcher(db, auth, timing); }
    private DispatchStore.Source source(long version, Instant until) {
        return new DispatchStore.Source("12345678",version,"a".repeat(64),"b".repeat(64),true,db.now(),until,false);
    }
    private Input input(long version, String policy) {
        return new Input("12345678",version,"a".repeat(64),1,1,"b".repeat(64),policy,manifest,"c".repeat(64),2);
    }
    private PrimaryMessage start() {
        dispatcher.prepare(input(1,"p1"));
        return dispatcher.pull(key, token, 1).orElseThrow();
    }
    private PrimaryMessage message(PrimaryMessage assignment, String kind, Object value) {
        var fields = new HashMap<>(assignment.fields());
        fields.keySet().removeAll(Set.of("manifestId","acceptByUs","leaseUntilUs"));
        fields.put("messageId",UUID.randomUUID().toString());
        fields.put("type", kind);
        if (kind.equals("ERROR")) fields.put("errorCode", value);
        if (kind.equals("PROGRESS")) {
            fields.put("progressSeq",value);
            fields.put("substep","PARSE");
        }
        if (kind.equals("SUBMIT")) {
            fields.put("artifactId",UUID.randomUUID().toString());
            fields.put("artifactHash","d".repeat(64));
        }
        return PrimaryMessage.create(fields);
    }
    private PrimaryMessage send(PrimaryMessage report, String decision) {
        var reply = dispatcher.report(key, token, PrimaryMessage.decode(report.encode()));
        reply.requireReceiptFor(report);
        assertThat(reply.fields().get("decision")).isEqualTo(decision);
        return reply;
    }

    @Test
    void immutableInputsAndCurrentAuthority() {
        var value = input(1,"p1");
        db.source = source(1,db.time);
        assertThatThrownBy(() -> dispatcher.prepare(value)).hasMessage("INPUT_BLOCKED");
        db.source = source(1,null);
        assertThat(dispatcher.prepare(value)).isOne();
        assertThat(restart().prepare(value)).isOne();
        assertThatThrownBy(() -> dispatcher.prepare(input(1,"p2"))).hasMessage("INPUT_CONFLICT");
        db.source = source(2,null);
        assertThat(dispatcher.pull(key, token, 1)).isEmpty();
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
        assertThat(db.attempts).isEmpty();
    }

    @Test
    void twoMastersCompeteAndCanReplayExactlyOneCommittedAssignment() throws Exception {
        dispatcher.prepare(input(1,"p1"));
        try (var pool = Executors.newFixedThreadPool(8)) {
            var requests = new ArrayList<java.util.concurrent.Future<Optional<PrimaryMessage>>>();
            for (int i = 0; i < 16; i++) {
                boolean first = i % 2 == 0;
                requests.add(pool.submit(() -> first ? restart().pull(key,token,1) : restart().pull(other,second,2)));
            }
            var hashes = new HashSet<String>();
            for (var request : requests) request.get().ifPresent(m -> hashes.add(m.payloadHash()));
            assertThat(hashes).hasSize(1);
            assertThat(db.attempts).hasSize(1);
            assertThat(db.tasks.get(1L).epoch()).isOne();
        }
    }

    @Test
    void assignmentAndReceiptReplayAndBusyWorker() {
        var job = start();
        dispatcher.prepare(input(2,"p1"));
        db.time = db.time.plusSeconds(1);
        assertThat(restart().pull(key,token,1).orElseThrow().encode()).isEqualTo(job.encode());
        var report = message(job,"ACCEPT",null);
        var receipt = send(report,"ACCEPTED");
        assertThat(restart().report(key,token,report).encode()).isEqualTo(receipt.encode());
        assertThat(dispatcher.pull(key,token,1)).isEmpty();
        assertThat(db.receipts).hasSize(1);
        assertThat(db.attempts).hasSize(1);
        assertThat(dispatcher.pull(other,second,2)).isPresent();
    }

    @Test
    void progressCannotBeReplayedToRenewAndHeartbeatDoesNotHelp() {
        var job = start();
        send(message(job,"PROGRESS",1),"REJECTED");
        send(message(job,"ACCEPT",null),"ACCEPTED");
        db.time = db.time.plusSeconds(3);
        send(message(job,"PROGRESS",2),"ACCEPTED");
        var before = db.attempts.get(1L);
        db.time = db.time.plusSeconds(2);
        send(message(job,"PROGRESS",2),"REJECTED");
        send(message(job,"PROGRESS",1),"REJECTED");
        registry.heartbeat(key,token,1);
        assertThat(db.attempts.get(1L)).isEqualTo(before);
        db.time = before.due();
        db.beforeReap = () -> send(message(job,"ERROR","INTERNAL"),"STALE");
        assertThat(dispatcher.scan(1)).isZero();
        assertThat(db.events).contains("NO_PROGRESS");
        assertThat(db.tasks.get(1L).failures()).isOne();
    }

    @Test
    void runLimitCapsEveryExtension() {
        var job = start();
        send(message(job,"ACCEPT",null),"ACCEPTED");
        for (int i = 1; i <= 2; i++) {
            db.time = db.time.plusSeconds(4);
            send(message(job,"PROGRESS",i),"ACCEPTED");
        }
        var run = db.attempts.get(1L);
        assertThat(run.deadline()).isEqualTo(run.end());
        db.time = run.end();
        send(message(job,"PROGRESS",3),"STALE");
        assertThat(db.events).contains("RUN_TIMEOUT");
    }

    @Test
    void reportedFailureBackoffThenNewLeaseAndOldReport() {
        var job = start();
        var error = message(job,"ERROR","MODEL_UNAVAILABLE");
        var reply = send(error,"ACCEPTED");
        var failed = db.tasks.get(1L);
        assertThat(failed.status()).isEqualTo("FAILED");
        assertThat(failed.retry()).isBetween(db.time.plusSeconds(1),db.time.plusSeconds(2));
        db.time = failed.retry().minusNanos(1000);
        assertThat(dispatcher.pull(other,second,2)).isEmpty();
        db.time = failed.retry();
        var next = restart().pull(other,second,2).orElseThrow();
        assertThat(next.fields().get("leaseEpoch")).isEqualTo(2L);
        assertThat(send(error,"ACCEPTED").encode()).isEqualTo(reply.encode());
        send(message(job,"ACCEPT",null),"STALE");
        send(message(job,"SUBMIT",null),"STALE");
        assertThat(db.tasks.get(1L).failures()).isOne();
        db.time = db.attempts.get(2L).acceptBy();
        assertThat(restart().scan(1)).isOne();
        assertThat(restart().scan(1)).isZero();
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
        assertThat(db.tasks.get(1L).retry()).isNull();
        assertThat(db.events).containsSubsequence("MODEL_UNAVAILABLE","RETRY_READY","CP1","ACCEPT_TIMEOUT");
    }

    @Test
    void blocksInvalidInputAndRejectsPrematureSubmission() {
        var job = start();
        send(message(job,"SUBMIT",null),"REJECTED");
        send(message(job,"ERROR","INPUT_INVALID"),"ACCEPTED");
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
    }

    @Test
    void changedRightsStopCurrentAttemptWithoutAnotherFailure() {
        var job = start();
        db.source = source(2,null);
        send(message(job,"ACCEPT",null),"STALE");
        assertThat(db.attempts.get(1L).state()).isEqualTo("REVOKED");
        assertThat(db.tasks.get(1L).failures()).isZero();
        assertThat(dispatcher.pull(other,second,2)).isEmpty();
    }

    @Test
    void wrongOwnerIsNotAReceiptAndConflictIsolatesUntilExpiry() {
        var job = start();
        var accepted = message(job,"ACCEPT",null);
        assertThatThrownBy(() -> dispatcher.report(other,second,accepted)).hasMessage("WORKER_DENIED");
        assertThat(db.receipts).isEmpty();
        send(accepted,"ACCEPTED");
        var collision = new HashMap<>(message(job,"ERROR","INTERNAL").fields());
        collision.put("messageId",accepted.fields().get("messageId"));
        send(PrimaryMessage.create(collision),"REJECTED");
        assertThat(db.receipts).hasSize(1);
        assertThat(db.receipts.values().iterator().next().hash()).isEqualTo(accepted.payloadHash());
        assertThat(db.nodes.get(key).availability()).isEqualTo(WorkerRegistry.Availability.ISOLATED);
        assertThat(dispatcher.pull(other,second,2)).isEmpty();
        db.time = db.attempts.get(1L).deadline();
        assertThat(dispatcher.scan(1)).isOne();
        assertThat(db.tasks.get(1L).failures()).isOne();
    }

    @Test
    void auditFailureRollsBackBothAssignmentAndAcknowledgement() {
        dispatcher.prepare(input(1,"p1"));
        db.failAudit = true;
        assertThatThrownBy(() -> dispatcher.pull(key,token,1)).hasMessage("AUDIT_FAILURE");
        assertThat(db.attempts).isEmpty();
        assertThat(db.tasks.get(1L).epoch()).isZero();
        db.failAudit = false;
        var report = message(start(),"ERROR","INTERNAL");
        db.failAudit = true;
        assertThatThrownBy(() -> dispatcher.report(key,token,report)).hasMessage("AUDIT_FAILURE");
        assertThat(db.receipts).isEmpty();
        assertThat(db.tasks.get(1L).status()).isEqualTo("RUNNING");
        assertThat(db.attempts.get(1L).state()).isEqualTo("ASSIGNED");
        db.failAudit = false;
        send(report,"ACCEPTED");
    }

    @Test
    void supersededTaskReleasesWorkerButDoesNotMutateReplacement() {
        var job = start();
        var old = db.tasks.get(1L);
        db.tasks.put(1L,new DispatchStore.Task(1,old.input(),old.hash(),false,old.status(),
                old.revision()+1,old.epoch(),0,null));
        var replacement = dispatcher.prepare(input(1,"p2"));
        assertThat(dispatcher.scan(1)).isOne();
        assertThat(db.attempts.get(1L).state()).isEqualTo("REVOKED");
        assertThat(dispatcher.pull(key,token,1).orElseThrow().fields().get("taskId")).isEqualTo(replacement);
        send(message(job,"ERROR","INTERNAL"),"STALE");
        assertThat(db.tasks.get(replacement).failures()).isZero();
    }

    @Test
    void leaseCanExpireBeforeProgressDueAndLateAcceptanceIsStale() {
        var manager = new PrimaryDispatcher(db,auth,new Timing(ofSeconds(1),ofSeconds(2),
                ofSeconds(3),ofSeconds(5),ofSeconds(1),ofSeconds(8)));
        manager.prepare(input(1,"p1"));
        var job = manager.pull(key,token,1).orElseThrow();
        var report = message(job,"ACCEPT",null);
        assertThat(manager.report(key,token,report).fields().get("decision")).isEqualTo("ACCEPTED");
        db.time = db.time.plusSeconds(2);
        assertThat(manager.scan(1)).isOne();
        assertThat(db.events).contains("LEASE_EXPIRED");
        db.time = db.tasks.get(1L).retry();
        var next = manager.pull(key,token,1).orElseThrow();
        db.time = db.time.plusSeconds(1);
        var late = message(next,"ACCEPT",null);
        assertThat(manager.report(key,token,late).fields().get("decision")).isEqualTo("STALE");
        assertThat(db.events).contains("ACCEPT_TIMEOUT");
    }

    @Test
    void retirementPreservesPinnedWorkOnly() {
        var pinned = input(1,"p1");
        dispatcher.prepare(pinned);
        var s = db.source;
        db.source = new DispatchStore.Source(s.corp(),s.rights(),s.content(),s.bundle(),true,s.checked(),null,true);
        assertThatThrownBy(() -> dispatcher.prepare(input(2,"p1"))).hasMessage("INPUT_BLOCKED");
        assertThat(dispatcher.prepare(pinned)).isOne();
        var job = dispatcher.pull(key,token,1).orElseThrow();
        send(message(job,"ACCEPT",null),"ACCEPTED");
        db.source = new DispatchStore.Source(s.corp(),s.rights(),s.content(),s.bundle(),false,s.checked(),null,false);
        send(message(job,"PROGRESS",1),"STALE");
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
    }

    @EnableBatchProcessing
    static class BatchConfig {}

    @Test
    void springBatchChecksWorkerAndAssignmentAfterRestart() throws Exception {
        start();
        db.time = db.time.plusSeconds(20);
        try (var context = new AnnotationConfigApplicationContext(BatchConfig.class)) {
            var job = MasterJobs.monitor(context.getBean(JobRepository.class), registry, restart(), 10);
            var execution = context.getBean(JobOperator.class).start(job,new JobParametersBuilder()
                    .addString("runId","synthetic").toJobParameters());
            assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);
        }
        assertThat(db.tasks.get(1L).status()).isEqualTo("FAILED");
        assertThat(db.nodes.get(key).availability()).isEqualTo(WorkerRegistry.Availability.SUSPECT);
        assertThat(dispatcher.pull(key,token,1)).isEmpty();
    }
}
