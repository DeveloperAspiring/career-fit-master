package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import org.junit.jupiter.api.Test;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.Checkpoints.*;
import static org.assertj.core.api.Assertions.*;
import static java.time.Duration.ofSeconds;
import static kr.dartbatch.master.Checkpoints.Outcome.*;

class CheckpointTest {
    static class Files implements Storage {
        boolean intact = true;
        int captures;
        Runnable during = () -> {};
        public Artifact capture(PrimaryMessage msg, PrimaryDispatcher.Input input) {
            captures++;
            during.run();
            return new Artifact((String)msg.fields().get("artifactId"),(String)msg.fields().get("artifactHash"),
                    msg.kind()==PrimaryMessage.Kind.CHECKPOINT?"structure-v1":"primary-v1");
        }
        public boolean intact(Artifact artifact) { return intact; }
        public void provision(PrimaryMessage job,Artifact mark) { assertThat(intact).isTrue(); }
    }
    final Files files = new Files();
    final PrimaryDispatcherTest fixture = new PrimaryDispatcherTest();
    final DispatchMemory db = fixture.db;
    final Config config = new Config(new Policy("master",ofSeconds(15),ofSeconds(1),2),files);
    final PrimaryDispatcher master = restart();
    final PrimaryMessage assignment;
    static final Review PASS = new Review(Verdict.PASSED,"b".repeat(64));

    CheckpointTest() {
        master.prepare(new PrimaryDispatcher.Input("12345678",1,"a".repeat(64),1,1,"b".repeat(64),
                "v1",UUID.randomUUID(),"d".repeat(64),2));
        assignment = pull();
        send(report("ACCEPT"),"ACCEPTED");
    }

    PrimaryDispatcher restart() { return new PrimaryDispatcher(db,fixture.auth,fixture.timing,config); }
    PrimaryMessage pull() { return master.pull(fixture.key,fixture.token,1).orElseThrow(); }
    PrimaryMessage report(String kind) {
        var fields = new HashMap<>(assignment.fields());
        fields.keySet().removeAll(Set.of("manifestId","acceptByUs","leaseUntilUs"));
        fields.put("type",kind);
        fields.put("messageId",UUID.randomUUID().toString());
        if (kind.equals("ERROR")) fields.put("errorCode","INTERNAL");
        if (kind.equals("CHECKPOINT")) fields.put("ordinal",1);
        if (kind.equals("CHECKPOINT") || kind.equals("SUBMIT")) {
            fields.put("artifactId",UUID.randomUUID().toString());
            fields.put("artifactHash","d".repeat(64));
        }
        return PrimaryMessage.create(fields);
    }
    PrimaryMessage send(PrimaryMessage msg,String decision) {
        var reply=master.report(fixture.key,fixture.token,msg);
        assertThat(reply.fields().get("decision")).isEqualTo(decision);
        return reply;
    }
    Ticket submit() {
        send(report("SUBMIT"),"ACCEPTED");
        return master.checkpoints().ticket(1).orElseThrow();
    }
    @Test
    void currentReportRecheckedAfterIOAndExpiredAtEquality() {
        files.during = () -> db.time=db.attempts.get(1L).deadline();
        send(report("SUBMIT"),"STALE");
        assertThat(db.marks).isEmpty();
        assertThat(db.tasks.get(1L).failures()).isOne();
    }

    @Test
    void checkpointReceiptFailureRollsBackAndDuplicateDoesNotReadStorage() {
        var cp2=report("CHECKPOINT");
        db.failHistory=true;
        assertThatThrownBy(() -> send(cp2,"ACCEPTED")).hasMessage("HISTORY_FAILURE");
        assertThat(db.marks).isEmpty();
        assertThat(db.receipts).hasSize(1);
        db.failHistory=false;
        send(cp2,"ACCEPTED");
        send(cp2,"ACCEPTED");
        send(report("CHECKPOINT"),"REJECTED");
        assertThat(files.captures).isEqualTo(2);
        assertThat(db.marks).hasSize(1);
    }

    @Test
    void corruptIntermediateNeverResumes() {
        send(report("CHECKPOINT"),"ACCEPTED");
        send(report("ERROR"),"ACCEPTED");
        db.time=db.tasks.get(1L).retry();
        files.intact=false;
        assertThat(pull().fields()).doesNotContainKey("resumeId");
        assertThat(db.view(1).state()).isEqualTo("INVALID");
    }

    @Test
    void lostReceiptAndAdoptionCommitReplay() {
        var msg=report("SUBMIT");
        db.failHistory=true;
        assertThatThrownBy(() -> send(msg,"ACCEPTED")).hasMessage("HISTORY_FAILURE");
        assertThat(db.grants).isEmpty();
        assertThat(db.marks).isEmpty();
        assertThat(db.attempts.get(1L).state()).isEqualTo("EXECUTING");
        db.failHistory=false;
        var reply=send(msg,"ACCEPTED");
        var service=restart().checkpoints();
        var ticket=service.ticket(1).orElseThrow();
        db.time=db.time.plusSeconds(10);
        assertThat(master.scan(5)).isZero();
        send(report("ERROR"),"STALE");
        db.failHistory=true;
        assertThatThrownBy(() -> service.verify(ticket,t->PASS)).hasMessage("HISTORY_FAILURE");
        assertThat(db.results).isEmpty();
        assertThat(db.view(1).state()).isEqualTo("PENDING");
        assertThat(db.grants.get(1L).state()).isEqualTo("VERIFYING");
        db.failHistory=false;
        var adopted=service.verify(ticket,t->PASS);
        assertThat(adopted.outcome()).isEqualTo(ADOPTED);
        assertThat(restart().checkpoints().verify(ticket,t->{throw new AssertionError();})).isEqualTo(adopted);
        assertThat(send(msg,"ACCEPTED").encode()).isEqualTo(reply.encode());
        assertThat(db.results).hasSize(1);
        assertThat(db.tasks.get(1L).status()).isEqualTo("DONE");
        assertThat(db.tasks.get(1L).failures()).isZero();
    }

    @Test
    void expiredVerifierAndTemporaryFailureExhaustOnlyCandidateBudget() {
        var first=submit();
        var service=restart().checkpoints();
        db.time=first.until();
        assertThat(service.verify(first,t->PASS).outcome()).isEqualTo(STALE);
        assertThat(service.recover(10)).isZero();
        db.time=db.time.plusSeconds(1);
        assertThat(service.recover(10)).isOne();
        var second=service.ticket(1).orElseThrow();
        assertThat(second.epoch()).isEqualTo(2);
        assertThat(service.verify(first,t->PASS).outcome()).isEqualTo(STALE);
        assertThat(service.verify(second,t->new Review(Verdict.TEMPORARY,"1".repeat(64))).outcome()).isEqualTo(HELD);
        assertThat(db.view(1).failures()).isEqualTo(2);
        assertThat(db.tasks.get(1L).failures()).isZero();
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
        assertThat(db.attempts).hasSize(1);
    }

    @Test
    void damagedCandidateInvalidatesOriginExactlyOnce() {
        send(report("CHECKPOINT"),"ACCEPTED");
        var ticket=submit();
        var service=master.checkpoints();
        assertThat(service.verify(ticket,t->{files.intact=false;return PASS;}).outcome()).isEqualTo(RETRY_TASK);
        assertThat(db.view(1).state()).isEqualTo("INVALID");
        assertThat(db.view(2).state()).isEqualTo("REJECTED");
        assertThat(service.verify(ticket,t->PASS).outcome()).isEqualTo(STALE);
        assertThat(db.tasks.get(1L).failures()).isOne();
    }

    @Test
    void changedRightsPreventPassDuringValidation() {
        var ticket=submit();
        var decision=master.checkpoints().verify(ticket,t->{db.source=null;return PASS;});
        assertThat(decision.outcome()).isEqualTo(BLOCKED);
        assertThat(db.results).isEmpty();
        assertThat(db.tasks.get(1L).status()).isEqualTo("HELD");
    }
}
