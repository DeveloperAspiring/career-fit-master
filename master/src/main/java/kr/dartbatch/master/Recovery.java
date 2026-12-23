package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.util.function.Function;
import kr.dartbatch.master.DispatchStore.*;
import kr.dartbatch.master.CheckpointStore.Mark;
import kr.dartbatch.master.Checkpoints.*;

/** Protected master interface. Operator identities are supplied by the authenticated caller. */
public final class Recovery {
    public enum Scope { TASK, VERIFY }
    public record Approval(UUID id,String operator,long task,long revision,Scope scope,long extra,String evidence) {
        public Approval {
            Objects.requireNonNull(id);
            Objects.requireNonNull(scope);
            if (!operator.matches("[A-Za-z0-9_.-]{1,64}") || task<=0 || revision<=0 || extra<=0
                    || extra>4294967295L || !evidence.matches("[0-9a-f]{64}"))
                throw new IllegalArgumentException("INVALID_APPROVAL");
        }
    }

    private final PrimaryDispatcher master;
    private final DispatchStore db;
    private final Set<String> operators;

    public Recovery(PrimaryDispatcher master,Set<String> operators) {
        this.master=master;
        this.db=master.store;
        this.operators=Set.copyOf(operators);
    }

    private static void require(boolean condition) {
        if (!condition) throw new IllegalStateException("RECOVERY_CONFLICT");
    }

    /** Returns the committed state version, including after an ambiguous response. */
    public long release(Approval request) {
        if (!operators.contains(request.operator())) throw new SecurityException("OPERATOR_DENIED");
        return db.atomic(() -> {
            var ctx = master.lock(new Candidate(request.task(),0));
            var prior = db.approval(request.id());
            long revision=Math.incrementExact(request.revision());
            if (prior!=null) {
                require(prior.equals(request));
                return revision;
            }
            var task = ctx.task();
            require(task.current() && task.status().equals("HELD") && task.revision()==request.revision());
            long last = db.attemptId(task.id(),task.epoch());
            require(last>0);
            var a = db.lockAttempt(last);
            require(a.task()==task.id() && a.epoch()==task.epoch());
            Mark mark=db.checkpoint(last,"CP3");
            if (mark!=null) mark=db.lockMark(mark.id());
            Ticket previous=mark==null ? null : db.latest(mark.id());
            Instant now=db.now();
            require(ctx.valid(now));
            Ticket ticket=null;
            Task next;
            if (request.scope()==Scope.VERIFY) {
                require(mark!=null && mark.state().equals("HELD") && mark.input().equals(task.hash())
                        && mark.task()==task.id() && mark.attempt()==a.id() && mark.epoch()==task.epoch()
                        && a.state().equals("VERIFYING") && Set.of("ERROR","EXPIRED").contains(previous.state()));
                long budget=mark.failures()+request.extra();
                require(budget<=4294967295L);
                var retry=new Mark(mark.id(),task.id(),a.id(),mark.epoch(),mark.receipt(),"CP3",mark.input(),
                        mark.file(),"PENDING",mark.failures(),budget,null);
                db.change(mark,retry,now,"VERIFY_RELEASE");
                ticket=master.checkpoints().reissue(retry,previous,now);
                next=task.transition("RUNNING",task.epoch(),task.failures(),null);
            } else {
                require(!a.owned() && !a.state().equals("VERIFYING") && !a.state().equals("SUCCEEDED")
                        && (mark==null || mark.state().equals("REJECTED")));
                long budget=task.failures()+request.extra();
                require(budget<=4294967295L);
                var i=task.input();
                var input=new PrimaryDispatcher.Input(i.corp(),i.version(),i.content(),i.rights(),i.release(),
                        i.bundle(),i.policy(),i.manifest(),i.manifestHash(),budget,i.parent());
                next=new Task(task.id(),input,task.hash(),true,"READY",revision,task.epoch(),task.failures(),null);
            }
            db.release(task,next,a,request,ticket,now);
            return revision;
        });
    }

    /** Re-read live DB authority. No persisted framework cursor can override a terminal business decision. */
    public int sweep(int limit) {
        if (limit<1 || limit>1000) throw new IllegalArgumentException("INVALID_SCAN_LIMIT");
        int changed=0;
        for (var candidate:db.suspectInputs(limit)) {
            if (db.atomic(() -> {
                var ctx=master.lock(candidate);
                var task=ctx.task();
                Instant now=db.now();
                if (!task.current() || ctx.valid(now)) return false;
                if (ctx.live()) {
                    master.finish(ctx,now,null,"REVOKED","INPUT_BLOCKED",true);
                } else if (ctx.attempt()!=null && ctx.attempt().state().equals("VERIFYING")) {
                    return master.checkpoints().checkAuthority(ctx.attempt().id());
                } else if (Set.of("READY","FAILED").contains(task.status())) {
                    master.transition(task,task.transition("HELD",task.epoch(),task.failures(),null),
                            null,null,now,"INPUT_BLOCKED");
                } else return false;
                return true;
            })) changed++;
        }
        return changed+master.checkpoints().recover(limit)+master.scan(limit);
    }

    /** Called from a separate job so a slow verifier does not delay lease recovery. */
    public List<Decision> verifyOpen(int limit,Function<Target,Review> verifier) {
        if (limit<1 || limit>1000) throw new IllegalArgumentException("INVALID_SCAN_LIMIT");
        Objects.requireNonNull(verifier);
        var coordinator=master.checkpoints();
        var decisions=new ArrayList<Decision>();
        for (long id:db.openChecks(coordinator.owner(),limit))
            coordinator.ticket(id).ifPresent(ticket->decisions.add(coordinator.verify(ticket,verifier)));
        return List.copyOf(decisions);
    }
}
