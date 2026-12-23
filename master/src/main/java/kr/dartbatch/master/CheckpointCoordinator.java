package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.util.function.Function;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.Checkpoints.*;
import kr.dartbatch.master.CheckpointStore.Mark;
import kr.dartbatch.master.DispatchStore.*;
import kr.dartbatch.master.PrimaryDispatcher.Locked;
import static kr.dartbatch.master.DispatchWire.id;

/** Shares the dispatch transaction. File and domain checks run between two fenced reads. */
public final class CheckpointCoordinator {
    private final PrimaryDispatcher master;
    private final DispatchStore db;
    private final Policy policy;
    private final Storage storage;

    CheckpointCoordinator(PrimaryDispatcher master,Config config,DispatchStore db) {
        this.master=master;
        this.db=db;
        this.policy=config.policy();
        this.storage=config.storage();
    }

    record Resume(Mark mark, boolean intact) {}

    Resume inspectResume(Candidate candidate) {
        if (candidate.attempt()!=0) return null;
        var mark = db.latestStructure(candidate.task());
        if (mark == null) return null;
        try {
            return new Resume(mark,storage.intact(mark.file()));
        } catch (java.io.UncheckedIOException unavailable) {
            return null; // CP2 is optional. Do not assert permanent loss.
        }
    }

    long bindable(Locked ctx,Resume resume) {
        if (resume == null || ctx.attempt()!=null) return 0;
        var mark = db.lockMark(resume.mark().id());
        if (!mark.equals(resume.mark()) || !mark.reusable(ctx.task(),Math.incrementExact(ctx.task().epoch()))
                || db.resumed(mark.attempt()) != 0) return 0;
        if (resume.intact()) return mark.id();
        invalidate(mark,db.now(),"CP2_CORRUPT");
        return 0;
    }

    void deliver(PrimaryMessage job) {
        var file = db.atomic(() -> {
            var ctx = master.lock(new Candidate(id(job,"taskId"),id(job,"attemptId")));
            var mark = db.lockMark(id(job,"resumeId"));
            var a = ctx.attempt();
            Instant now = db.now();
            if (!ctx.live() || !ctx.valid(now) || !a.state().equals("ASSIGNED") || !now.isBefore(a.deadline())
                    || !mark.reusable(ctx.task(),a.epoch()) || db.resumed(a.id())!=mark.id()
                    || a.worker()!=id(job,"workerId") || a.epoch()!=id(job,"leaseEpoch"))
                throw WorkerAuth.denied();
            return mark.file();
        });
        storage.provision(job,file);
    }

    boolean allowed(Locked ctx,PrimaryMessage msg) {
        var a = ctx.attempt();
        if (msg.kind()==PrimaryMessage.Kind.CHECKPOINT)
            return id(msg,"ordinal")==1 && db.resumed(a.id())==0 && db.checkpoint(a.id(),"CP2")==null;
        return db.checkpoint(a.id(),"CP3")==null && (ctx.task().input().parent()==null
                || db.resumed(a.id())!=0 || db.checkpoint(a.id(),"CP2")!=null);
    }

    Artifact capture(PrimaryMessage msg,PrimaryDispatcher.Input input) {
        var file = storage.capture(msg,input);
        if (!file.hash().equals(msg.fields().get("artifactHash"))
                || !file.format().equals(input.format(msg.kind()==PrimaryMessage.Kind.CHECKPOINT)))
            throw new IllegalArgumentException("ARTIFACT_MISMATCH");
        return file;
    }

    void receive(Locked ctx,PrimaryMessage msg,long receipt,Artifact file,Instant now) {
        var a = ctx.attempt();
        boolean middle = msg.kind()==PrimaryMessage.Kind.CHECKPOINT;
        Mark mark = db.insertMark(a,ctx.task().hash(),receipt,file,middle,now,policy.failureLimit());
        if (middle) {
            db.history(mark,null,null,now,"CP2",null,"REUSABLE");
            return;
        }
        var verifying = a.stop("VERIFYING");
        db.saveAttempt(a,verifying,now,"CP3");
        var ticket = db.issue(mark,1,policy.verifier(),now,now.plus(policy.window()));
        db.history(mark,ticket,null,now,"CP3",a.state(),"VERIFYING");
    }

    private record Context(Locked ctx,Mark mark,Ticket grant,Mark origin,Instant now) {
        boolean current() {
            return ctx.task().current() && ctx.task().epoch()==ctx.attempt().epoch()
                    && ctx.task().hash().equals(mark.input()) && ctx.valid(now);
        }
        boolean pending() {
            return ctx.task().status().equals("RUNNING") && ctx.attempt().state().equals("VERIFYING")
                    && mark.state().equals("PENDING");
        }
    }

    private Context context(long id) {
        var hint = db.view(id);
        var ctx = master.lock(new Candidate(hint.task(),hint.attempt()));
        var mark = db.lockMark(id);
        if (!mark.point().equals("CP3") || mark.task()!=ctx.task().id() || mark.attempt()!=ctx.attempt().id()
                || mark.epoch()!=ctx.attempt().epoch()) throw WorkerAuth.denied();
        Mark origin=null;
        if(ctx.task().input().parent()!=null) {
            long resume=db.resumed(mark.attempt());
            var cp=resume==0?db.checkpoint(mark.attempt(),"CP2"):db.lockMark(resume);
            if(cp!=null) {
                cp=db.lockMark(cp.id());
                if(cp.point().equals("CP2") && cp.state().equals("REUSABLE")
                        && cp.file().format().equals(ctx.task().input().format(true))
                        && cp.task()==mark.task() && cp.input().equals(mark.input())
                        && (resume==0 ? cp.attempt()==mark.attempt() && cp.epoch()==mark.epoch()
                            : cp.epoch()<mark.epoch() && db.resumed(cp.attempt())==0)) origin=cp;
            }
        }
        return new Context(ctx,mark,db.latest(id),origin,db.now());
    }

    /** Poll by attempt after restart. Old worker deadlines do not govern the candidate. */
    public Optional<Ticket> ticket(long attempt) {
        var candidate = db.checkpoint(attempt,"CP3");
        if (candidate == null) return Optional.empty();
        return db.atomic(() -> {
            var c = context(candidate.id());
            if (!owner().equals(c.grant().owner()) || !c.pending() || !c.current() || !c.grant().state().equals("VERIFYING")
                    || !c.now().isBefore(c.grant().until())) return Optional.empty();
            return Optional.of(c.grant());
        });
    }

    private static Decision outcome(Outcome next) { return new Decision(next,null); }

    private Decision fence(Context c,Ticket ticket) {
        Ticket grant = c.grant();
        if (!owner().equals(ticket.owner()) || grant.id()!=ticket.id() || grant.epoch()!=ticket.epoch() || !grant.owner().equals(ticket.owner())
                || grant.task()!=ticket.task() || grant.attempt()!=ticket.attempt() || !grant.until().equals(ticket.until()))
            return outcome(Outcome.STALE);
        if (grant.state().equals("PASSED")) {
            if (c.ctx().task().input().parent()!=null && !c.current()) return outcome(Outcome.BLOCKED);
            Long id = db.result(grant.task(),grant.id());
            return id == null ? outcome(Outcome.STALE) : new Decision(Outcome.ADOPTED,id);
        }
        if (!c.pending() || !grant.equals(ticket) || !grant.state().equals("VERIFYING")) return outcome(Outcome.STALE);
        if (!c.current() || c.ctx().task().input().parent()!=null && c.origin()==null) return block(c);
        if (!c.now().isBefore(grant.until())) {
            delay(c,"EXPIRED","VERIFY_TIMEOUT",null);
            return outcome(Outcome.STALE);
        }
        return null;
    }

    /** Only a trusted master verifier can call this. No implicit pass on a matching file digest. */
    public Decision verify(Ticket ticket,Function<Target,Review> verifier) {
        record Start(Context snapshot,Decision early) {}
        var start = db.atomic(() -> {
            var c = context(ticket.checkpoint());
            return new Start(c,fence(c,ticket));
        });
        if (start.early()!=null) return start.early();
        var snapshot = start.snapshot();
        var file = snapshot.mark().file();
        Review review;
        try {
            if (!storage.intact(file)) review = new Review(Verdict.DAMAGED,file.hash());
            else {
                review = verifier.apply(new Target(ticket,snapshot.ctx().task().input(),file));
                if (review.verdict()==Verdict.PASSED && !storage.intact(file))
                    review = new Review(Verdict.DAMAGED,file.hash());
            }
        } catch (java.io.UncheckedIOException temporary) {
            review = new Review(Verdict.TEMPORARY,file.hash());
        }
        var decision = review;
        return db.atomic(() -> {
            var c = context(ticket.checkpoint());
            Decision early = fence(c,ticket);
            if (early!=null) return early;
            if (!Objects.equals(c.origin(),snapshot.origin()) || !c.mark().equals(snapshot.mark()) || !c.ctx().task().equals(snapshot.ctx().task()))
                return outcome(Outcome.STALE);
            return switch (decision.verdict()) {
                case TEMPORARY -> delay(c,"ERROR","VERIFY_UNAVAILABLE",decision.evidence());
                case QUARANTINE, DAMAGED -> reject(c,decision);
                case PASSED -> adopt(c,decision.evidence());
            };
        });
    }

    private void invalidate(Mark mark,Instant now,String reason) {
        if (mark != null && mark.state().equals("REUSABLE")) {
            db.change(mark,mark.status("INVALID",0,null),now,reason);
            db.history(mark,null,null,now,reason,"REUSABLE","INVALID");
        }
    }

    private void invalidateOrigin(Context c) {
        taint(c.ctx().attempt(),c.now());
    }

    void taint(Attempt attempt,Instant now) {
        long origin = db.resumed(attempt.id());
        var mark = origin==0 ? db.checkpoint(attempt.id(),"CP2") : db.lockMark(origin);
        invalidate(mark,now,"CP2_TAINTED");
    }

    private Decision block(Context c) {
        var m=c.mark();
        var a=c.ctx().attempt();
        if (c.grant().state().equals("VERIFYING"))
            db.close(c.grant(),"REVOKED","INPUT_BLOCKED",c.now(),null);
        db.change(m,m.status("INVALID",m.failures(),null),c.now(),"INPUT_BLOCKED");
        invalidateOrigin(c);
        if (c.ctx().task().current()) master.finish(c.ctx(),c.now(),null,"REVOKED","INPUT_BLOCKED",true);
        else db.saveAttempt(a,a.stop("REVOKED"),c.now(),"SUPERSEDED");
        db.history(m,c.grant(),null,c.now(),"INPUT_BLOCKED","PENDING","INVALID");
        return outcome(Outcome.BLOCKED);
    }

    private Decision reject(Context c,Review review) {
        var m=c.mark();
        boolean hold = review.verdict()==Verdict.QUARANTINE;
        String reason = hold?"EVIDENCE_CONFLICT":"ARTIFACT_DAMAGED";
        db.close(c.grant(),"REJECTED",reason,c.now(),review.evidence());
        db.change(m,m.status("REJECTED",m.failures(),null),c.now(),reason);
        invalidateOrigin(c);
        master.finish(c.ctx(),c.now(),null,"REJECTED",reason,hold);
        db.history(m,c.grant(),null,c.now(),reason,"PENDING","REJECTED");
        return outcome(hold || c.ctx().task().failures()+1>=c.ctx().task().input().limit()
                ? Outcome.HELD : Outcome.RETRY_TASK);
    }

    private Decision delay(Context c,String state,String reason,String evidence) {
        var m=c.mark();
        var t=c.ctx().task();
        db.close(c.grant(),state,reason,c.now(),evidence);
        long failures = m.failures()+1;
        boolean hold = failures >= m.limit();
        var next = m.status(hold?"HELD":"PENDING",failures,hold?null:c.now().plus(policy.retryDelay()));
        db.change(m,next,c.now(),reason);
        if (hold) master.transition(t,t.transition("HELD",t.epoch(),t.failures(),null),
                c.ctx().attempt(),null,c.now(),"VERIFY_LIMIT");
        db.history(next,c.grant(),null,c.now(),reason,m.state(),next.state());
        return outcome(hold?Outcome.HELD:Outcome.RETRY_CHECK);
    }

    private Decision adopt(Context c,String evidence) {
        var m=c.mark();
        var task=c.ctx().task();
        var a=c.ctx().attempt();
        db.close(c.grant(),"PASSED","CP4",c.now(),evidence);
        db.change(m,m.status("ACCEPTED",m.failures(),null),c.now(),"CP4");
        long id=db.accept(task,m,c.grant(),c.now());
        var success=a.stop("SUCCEEDED");
        db.saveAttempt(a,success,c.now(),"CP4");
        master.transition(task,task.transition("DONE",task.epoch(),task.failures(),null),success,null,c.now(),"CP4");
        db.history(m,c.grant(),id,c.now(),"CP4","PENDING","ACCEPTED");
        return new Decision(Outcome.ADOPTED,id);
    }

    String owner() { return policy.verifier(); }

    Ticket reissue(Mark mark,Ticket previous,Instant now) {
        return db.issue(mark,Math.incrementExact(previous.epoch()),owner(),now,now.plus(policy.window()));
    }

    boolean checkAuthority(long attempt) {
        var mark=db.checkpoint(attempt,"CP3");
        if (mark==null) return false;
        var c=context(mark.id());
        if (!c.pending() || c.current()) return false;
        block(c);
        return true;
    }

    public int recover(int limit) {
        if (limit<1 || limit>1000) throw new IllegalArgumentException("INVALID_SCAN_LIMIT");
        int changed=0;
        for (var id : db.pendingChecks(limit)) {
            if (db.atomic(() -> {
                var c=context(id);
                if (!c.pending()) return false;
                if (!c.current()) { block(c); return true; }
                if (c.grant().state().equals("VERIFYING")) {
                    if (c.now().isBefore(c.grant().until())) return false;
                    delay(c,"EXPIRED","VERIFY_TIMEOUT",null);
                    return true;
                }
                var mark=c.mark();
                if (mark.retry()==null || c.now().isBefore(mark.retry()) || mark.failures()>=mark.limit())
                    return false;
                var next=mark.status("PENDING",mark.failures(),null);
                db.change(mark,next,c.now(),"VERIFY_RETRY");
                var fresh=reissue(next,c.grant(),c.now());
                db.history(next,fresh,null,c.now(),"VERIFY_RETRY",c.grant().state(),"VERIFYING");
                return true;
            })) changed++;
        }
        return changed;
    }
}
