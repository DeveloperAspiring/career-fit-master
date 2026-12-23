package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.Checkpoints.*;
import kr.dartbatch.master.Recovery.*;
import static org.assertj.core.api.Assertions.*;

class RecoveryTest {
    final CheckpointTest run=new CheckpointTest();
    final DispatchMemory db=run.db;
    final Recovery recovery=new Recovery(run.restart(),Set.of("operator"));

    private Approval action(Scope scope) {
        return new Approval(UUID.randomUUID(),"operator",1,db.tasks.get(1L).revision(),scope,1,"a".repeat(64));
    }

    private PrimaryMessage invalid() {
        var fields=new HashMap<>(run.report("ERROR").fields());
        fields.put("errorCode","INPUT_INVALID");
        return PrimaryMessage.create(fields);
    }

    @Test
    void explicitErrorAndReleaseAreEachCommittedOnce() {
        run.send(run.report("CHECKPOINT"),"ACCEPTED");
        var problem=invalid();
        run.send(problem,"ACCEPTED");
        run.send(problem,"ACCEPTED");
        assertThat(db.tasks.get(1L).failures()).isOne();
        assertThat(db.view(1).state()).isEqualTo("INVALID");
        var request=action(Scope.TASK);
        assertThatThrownBy(()->new Recovery(run.restart(),Set.of()).release(request)).hasMessage("OPERATOR_DENIED");
        assertThatThrownBy(()->recovery.release(action(Scope.VERIFY))).hasMessage("RECOVERY_CONFLICT");
        db.failAudit=true;
        assertThatThrownBy(()->recovery.release(request)).hasMessage("ACTION_FAILED");
        assertThat(db.actions).isEmpty();
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
        db.failAudit=false;
        db.loseResponse=value->value instanceof Long;
        assertThatThrownBy(()->recovery.release(request)).hasMessage("COMMIT_UNCERTAIN");
        db.loseResponse=value->false;
        assertThat(recovery.release(request)).isEqualTo(request.revision()+1);
        assertThat(db.actions).hasSize(1);
        assertThatThrownBy(()->recovery.release(new Approval(request.id(),"operator",1,request.revision(),
                Scope.TASK,2,request.evidence()))).hasMessage("RECOVERY_CONFLICT");
        assertThat(run.pull().fields()).doesNotContainKey("resumeId");
        assertThat(db.attempts.get(2L).epoch()).isEqualTo(2);
        db.time=db.attempts.get(2L).deadline();
        recovery.sweep(10);
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
        assertThatThrownBy(()->recovery.release(new Approval(UUID.randomUUID(),"operator",1,request.revision(),
                Scope.TASK,1,request.evidence()))).hasMessage("RECOVERY_CONFLICT");
    }

    @Test
    void cp0ReplayCannotUndoAnOperatorBudgetChange() {
        var original=db.tasks.get(1L).input();
        run.send(invalid(),"ACCEPTED");
        var request=new Approval(UUID.randomUUID(),"operator",1,db.tasks.get(1L).revision(),
                Scope.TASK,3,"e".repeat(64));
        recovery.release(request);
        assertThat(run.restart().prepare(original)).isOne();
        assertThat(db.tasks.get(1L).input().limit()).isEqualTo(4);
        assertThat(db.tasks.get(1L).failures()).isOne();
    }

    @Test
    void confirmedContaminationAndTemporaryStorageFailureAreDistinct() {
        var first=run.submit();
        var result=run.master.checkpoints().verify(first,t->{throw new java.io.UncheckedIOException(
                new java.io.IOException("offline"));});
        assertThat(result.outcome()).isEqualTo(Outcome.RETRY_CHECK);
        assertThat(db.tasks.get(1L).failures()).isZero();
        db.time=db.time.plusSeconds(1);
        recovery.sweep(5);
        var held=recovery.verifyOpen(1,t->new Review(Verdict.QUARANTINE,"d".repeat(64)));
        assertThat(held.getFirst().outcome()).isEqualTo(Outcome.HELD);
        assertThat(db.view(1).state()).isEqualTo("REJECTED");
        assertThat(db.results).isEmpty();
    }

    @Test
    void lostErrorAndRacingTimeoutDoNotDoubleCountOrReassignTwice() throws Exception {
        var lost=run.report("ERROR");
        db.time=db.attempts.get(1L).deadline();
        try (var pool=Executors.newFixedThreadPool(3)) {
            var one=pool.submit(()->recovery.sweep(5));
            var two=pool.submit(()->new Recovery(run.restart(),Set.of()).sweep(5));
            var late=pool.submit(()->run.send(lost,"STALE"));
            one.get();
            two.get();
            late.get();
        }
        assertThat(db.tasks.get(1L).failures()).isOne();
        db.time=db.tasks.get(1L).retry();
        db.loseResponse=value->value instanceof PrimaryMessage;
        assertThatThrownBy(run::pull).hasMessage("COMMIT_UNCERTAIN");
        db.loseResponse=value->false;
        var replay=run.restart().pull(run.fixture.key,run.fixture.token,1).orElseThrow();
        assertThat(replay.fields().get("attemptId")).isEqualTo(2L);
        assertThat(db.attempts).hasSize(2);
        run.send(lost,"STALE");
        assertThat(db.tasks.get(1L).failures()).isOne();
    }

    @Test
    void missingHeartbeatDoesNotPreventAuthenticatedLeaseSurrender() {
        var old=db.nodes.get(run.fixture.key);
        db.nodes.put(old.key(),new WorkerRegistry.Node(old.id(),old.key(),
                WorkerRegistry.Availability.SUSPECT,db.time.minusSeconds(1),db.time));
        run.send(run.report("ERROR"),"ACCEPTED");
        assertThat(db.tasks.get(1L).status()).isEqualTo("FAILED");
        assertThat(run.master.pull(old.key(),run.fixture.token,old.id())).isEmpty();
    }

    @Test
    void operatorCanOnlyResumeSameHeldCandidateWithoutWorkerRetry() {
        var initial=run.submit();
        db.time=initial.until();
        recovery.sweep(10);
        db.time=db.time.plusSeconds(1);
        recovery.sweep(10);
        var second=run.master.checkpoints().ticket(1).orElseThrow();
        db.time=second.until();
        recovery.sweep(10);
        assertThat(db.view(1).state()).isEqualTo("HELD");
        assertThatThrownBy(()->recovery.release(action(Scope.TASK))).hasMessage("RECOVERY_CONFLICT");
        var approval=action(Scope.VERIFY);
        var source=db.source;
        db.source=null;
        assertThatThrownBy(()->recovery.release(approval)).hasMessage("RECOVERY_CONFLICT");
        db.source=source;
        db.failAudit=true;
        assertThatThrownBy(()->recovery.release(approval)).hasMessage("ACTION_FAILED");
        assertThat(db.grants).hasSize(2);
        db.failAudit=false;
        recovery.release(approval);
        recovery.release(approval);
        assertThat(db.grants).hasSize(3);
        assertThat(db.view(1).limit()).isEqualTo(3);
        assertThat(db.attempts).hasSize(1);
        assertThat(db.tasks.get(1L).failures()).isZero();
        assertThat(recovery.verifyOpen(1,t->CheckpointTest.PASS).getFirst().outcome()).isEqualTo(Outcome.ADOPTED);
        assertThat(recovery.verifyOpen(1,t->CheckpointTest.PASS)).isEmpty();
    }

    @Test
    void revokedInputStopsActiveVerificationBeforeTimeout() {
        run.submit();
        db.source=null;
        assertThat(recovery.sweep(2)).isOne();
        assertThat(db.view(1).state()).isEqualTo("INVALID");
        assertThat(db.grants.get(1L).state()).isEqualTo("REVOKED");
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
        assertThat(recovery.verifyOpen(2,t->CheckpointTest.PASS)).isEmpty();
    }

    @Test
    void expiryAndReleaseCannotAcceptStaleOrCompletedGrant() {
        var ticket=run.submit();
        var result=run.master.checkpoints().verify(ticket,t->{
            db.time=ticket.until();
            assertThat(recovery.sweep(5)).isOne();
            return CheckpointTest.PASS;
        });
        assertThat(result.outcome()).isEqualTo(Outcome.STALE);
        assertThat(db.view(1).failures()).isOne();
        assertThat(db.results).isEmpty();
        assertThatThrownBy(()->recovery.release(action(Scope.VERIFY))).hasMessage("RECOVERY_CONFLICT");
        db.time=db.time.plusSeconds(1);
        recovery.sweep(5);
        recovery.verifyOpen(1,t->CheckpointTest.PASS);
        assertThatThrownBy(()->recovery.release(action(Scope.VERIFY))).hasMessage("RECOVERY_CONFLICT");
        assertThat(db.actions).isEmpty();
    }

    @Test
    void conflictingSubmissionKeepsOriginalCandidateAndIsolatesWorker() {
        var submit=run.report("SUBMIT");
        run.send(submit,"ACCEPTED");
        var conflict=new HashMap<>(submit.fields());
        conflict.put("artifactHash","f".repeat(64));
        run.send(PrimaryMessage.create(conflict),"REJECTED");
        assertThat(db.nodes.get(run.fixture.key).availability()).isEqualTo(WorkerRegistry.Availability.ISOLATED);
        assertThat(db.marks).hasSize(1);
        assertThat(db.view(1).file().hash()).isEqualTo(submit.fields().get("artifactHash"));
        assertThat(db.grants).hasSize(1);
    }

    @Test
    void twoVerifiersRaceOnOneCandidate() throws Exception {
        var ticket=run.submit();
        var gate=new java.util.concurrent.CyclicBarrier(2);
        java.util.function.Function<Target,Review> check=t->{
            try {gate.await(5,java.util.concurrent.TimeUnit.SECONDS);}
            catch(Exception ex) {throw new AssertionError(ex);}
            return CheckpointTest.PASS;
        };
        try (var pool=Executors.newFixedThreadPool(2)) {
            var first=pool.submit(()->run.restart().checkpoints().verify(ticket,check));
            var next=pool.submit(()->run.restart().checkpoints().verify(ticket,check));
            assertThat(first.get()).isEqualTo(next.get());
        }
        assertThat(db.results).hasSize(1);
    }

    @Test
    void separateBatchJobsRediscoverWorkAfterRestart() throws Exception {
        run.submit();
        var verifier=new AtomicInteger();
        try (var context=new AnnotationConfigApplicationContext(PrimaryDispatcherTest.BatchConfig.class)) {
            var repository=context.getBean(JobRepository.class);
            var operator=context.getBean(JobOperator.class);
            var monitor=MasterJobs.monitor(repository,run.fixture.registry,run.restart(),10);
            var check=MasterJobs.verify(repository,new Recovery(run.restart(),Set.of()),10,t->{
                verifier.incrementAndGet();
                return CheckpointTest.PASS;
            });
            for (var job:List.of(monitor,check,check)) {
                var params=new JobParametersBuilder().addString("runId",UUID.randomUUID().toString()).toJobParameters();
                assertThat(operator.start(job,params).getStatus()).isEqualTo(BatchStatus.COMPLETED);
            }
        }
        assertThat(verifier.get()).isOne();
        assertThat(db.results).hasSize(1);
    }
}
