package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.util.function.Supplier;
import kr.dartbatch.master.PrimaryDispatcher.Input;

class DispatchMemory extends CheckpointMemory implements DispatchStore {
    Source source;
    Map<Long, Task> tasks = new LinkedHashMap<>();
    Map<Long, Attempt> attempts = new LinkedHashMap<>();
    Map<String, Receipt> receipts = new HashMap<>();
    Map<UUID,Recovery.Approval> actions = new HashMap<>();
    java.util.function.Predicate<Object> loseResponse = value -> false;
    Runnable beforeReap = () -> {};

    @Override
    public synchronized <T> T atomic(Supplier<T> operation) {
        var requests = new HashMap<>(actions);
        var previous = new LinkedHashMap<>(tasks);
        var runs = new LinkedHashMap<>(attempts);
        var messages = new HashMap<>(receipts);
        T committed;
        try {
            committed = super.atomic(operation);
        } catch (RuntimeException ex) {
            actions = requests;
            tasks = previous;
            attempts = runs;
            receipts = messages;
            throw ex;
        }
        if (loseResponse.test(committed)) throw new IllegalStateException("COMMIT_UNCERTAIN");
        return committed;
    }

    public Route route(long id) {
        var task = tasks.get(id);
        return task == null ? null : new Route(task.input().version(), task.input().release());
    }
    public Source lockSource(long version, long release) { return source; }
    public Task findInput(long version, String hash) {
        return tasks.values().stream().filter(t -> t.input().version() == version
                && (t.current() || t.hash().equals(hash))).findFirst().orElse(null);
    }
    public Task lockTask(long id) { return tasks.get(id); }
    public Attempt lockAttempt(long id) { return attempts.get(id); }
    public synchronized Candidate active(long worker) {
        return attempts.values().stream().filter(a -> a.worker() == worker && a.owned())
                .map(a -> new Candidate(a.task(), a.id())).findFirst().orElse(null);
    }
    public synchronized List<Candidate> pending(int limit) {
        return tasks.values().stream().filter(t -> t.ready(time)).limit(limit)
                .map(t -> new Candidate(t.id(), 0)).toList();
    }
    public synchronized List<Candidate> expired(int limit) {
        var matches = attempts.values().stream().filter(a -> a.owned() && (!tasks.get(a.task()).current() || !time.isBefore(a.deadline())))
                .limit(limit).map(a -> new Candidate(a.task(), a.id())).toList();
        beforeReap.run();
        return matches;
    }
    public long insertTask(Input input, String hash, Instant now) {
        long id = tasks.size() + 1;
        tasks.put(id, new Task(id, input, hash, true, "READY", 1, 0, 0, null));
        return id;
    }
    public long insertAttempt(Task task, long worker, Instant now, Instant accept, Instant lease) {
        long id = attempts.size() + 1;
        attempts.put(id, new Attempt(id,task.id(),worker,task.epoch(),"ASSIGNED",now,accept,null,
                lease,0,null,null,null,null));
        return id;
    }
    public void saveTask(Task before, Task after, Instant now, String reason) {
        if (!tasks.replace(before.id(), before, after)) throw new IllegalStateException("CAS");
    }
    public void saveAttempt(Attempt before, Attempt after, Instant now, String reason) {
        if (!attempts.replace(before.id(), before, after)) throw new IllegalStateException("CAS");
    }
    public Receipt receipt(long worker, String message) { return receipts.get(worker + message); }
    public long receive(Attempt a, String message, String kind, Receipt value, Instant now, String reason) {
        if (receipts.putIfAbsent(a.worker() + message, value) != null) throw new IllegalStateException("DUPLICATE");
        return receipts.size();
    }
    public void audit(Task task, Attempt attempt, Long receipt, Instant now, String reason,
                      String before, String after, boolean transition) {
        if (failAudit) throw new IllegalStateException("AUDIT_FAILURE");
        events.add(reason);
    }

    @Override
    public synchronized List<Candidate> suspectInputs(int limit) {
        return tasks.values().stream().filter(t->t.current() && Set.of("READY","RUNNING","FAILED").contains(t.status())
                && (source==null || !source.valid(t.input(),time))).limit(limit)
                .map(t->new Candidate(t.id(),t.status().equals("RUNNING")?attemptId(t.id(),t.epoch()):0)).toList();
    }

    @Override
    public long attemptId(long task,long epoch) {
        return attempts.values().stream().filter(a->a.task()==task && a.epoch()==epoch)
                .map(Attempt::id).findFirst().orElse(0L);
    }

    @Override
    public boolean adjusted(long task) {
        return actions.values().stream().anyMatch(a->a.task()==task && a.scope()==Recovery.Scope.TASK);
    }

    @Override
    public Recovery.Approval approval(UUID action) { return actions.get(action); }

    @Override
    public void release(Task task,Task next,Attempt a,Recovery.Approval request,Checkpoints.Ticket ticket,Instant now) {
        saveTask(task,next,now,"RELEASE_HOLD");
        if (actions.putIfAbsent(request.id(),request)!=null || failAudit) throw new IllegalStateException("ACTION_FAILED");
        events.add("RELEASE_HOLD");
    }
}
