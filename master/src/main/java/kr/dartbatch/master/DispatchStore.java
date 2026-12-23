package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import kr.dartbatch.master.PrimaryDispatcher.Input;

interface DispatchStore extends WorkerStore, CheckpointStore {
    default kr.dartbatch.common.PrimaryMessage.Stage stage() {
        return kr.dartbatch.common.PrimaryMessage.Stage.PRIMARY;
    }
    record Source(String corp, long rights, String content, String bundle, boolean eligible,
                  Instant checked, Instant until, boolean retired, PrimaryDispatcher.Parent parent) {
        Source(String corp,long rights,String content,String bundle,boolean eligible,
               Instant checked,Instant until,boolean retired) {
            this(corp,rights,content,bundle,eligible,checked,until,retired,null);
        }
        boolean valid(Input input, Instant now) {
            return eligible && Objects.equals(parent,input.parent()) && corp.equals(input.corp()) && rights == input.rights()
                    && checked != null && !checked.isAfter(now) && (until == null || now.isBefore(until))
                    && content.equals(input.content()) && bundle.equals(input.bundle());
        }
    }

    record Task(long id, Input input, String hash, boolean current, String status, long revision,
                long epoch, long failures, Instant retry) {
        boolean ready(Instant now) {
            return current && failures < input.limit() && (status.equals("READY")
                    || (status.equals("FAILED") && retry != null && !now.isBefore(retry)));
        }

        Task transition(String next, long lease, long count, Instant when) {
            return new Task(id, input, hash, current, next, Math.incrementExact(revision), lease, count, when);
        }
    }

    record Attempt(long id, long task, long worker, long epoch, String state, Instant assigned,
                   Instant acceptBy, Instant accepted, Instant lease, long seq, String step,
                   Instant progress, Instant due, Instant end) {
        boolean owned() { return state.equals("ASSIGNED") || state.equals("EXECUTING"); }
        Instant deadline() {
            return accepted == null ? min(acceptBy, lease) : min(end, min(lease, due));
        }
        Attempt stop(String reason) { return stop(reason,step); }
        Attempt stop(String reason, String finalStep) {
            return new Attempt(id, task, worker, epoch, reason, assigned, acceptBy, accepted,
                    lease, seq, finalStep, progress, due, end);
        }
    }

    record Receipt(String hash, String decision) {}
    record Route(long version, long release) {}
    record Candidate(long task, long attempt) {}

    static Instant min(Instant a, Instant b) { return a.isBefore(b) ? a : b; }

    Route route(long task);
    Source lockSource(long version, long release);
    Task findInput(long version, String hash);
    Task lockTask(long task);
    Attempt lockAttempt(long id);
    Candidate active(long worker);
    List<Candidate> pending(int limit);
    List<Candidate> expired(int limit);
    long insertTask(Input input, String hash, Instant now);
    long insertAttempt(Task task, long worker, Instant now, Instant accept, Instant lease);
    void saveTask(Task before, Task after, Instant now, String reason);
    void saveAttempt(Attempt before, Attempt after, Instant now, String reason);
    Receipt receipt(long worker, String message);
    long receive(Attempt attempt, String message, String kind, Receipt value, Instant now, String reason);
    void audit(Task task, Attempt attempt, Long receipt, Instant now, String reason,
               String before, String after, boolean transition);
}
