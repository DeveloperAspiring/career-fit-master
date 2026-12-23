package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.util.function.Supplier;
import kr.dartbatch.master.DispatchStore.*;
import kr.dartbatch.master.Checkpoints.*;

abstract class CheckpointMemory extends WorkerMemory implements CheckpointStore {
    Map<Long,Mark> marks = new LinkedHashMap<>();
    Map<Long,Ticket> grants = new LinkedHashMap<>();
    Map<Long,Long> resumes = new HashMap<>(), results = new HashMap<>();
    boolean failHistory;

    @Override
    public synchronized <T> T atomic(Supplier<T> action) {
        var initial = new LinkedHashMap<>(marks);
        var tickets = new LinkedHashMap<>(grants);
        var origins = new HashMap<>(resumes);
        var accepted = new HashMap<>(results);
        try { return super.atomic(action); }
        catch (RuntimeException error) {
            marks=initial;
            grants=tickets;
            resumes=origins;
            results=accepted;
            throw error;
        }
    }
    public Mark checkpoint(long attempt,String point) {
        return marks.values().stream().filter(m->m.attempt()==attempt && m.point().equals(point))
                .findFirst().orElse(null);
    }
    public Mark latestStructure(long task) {
        return marks.values().stream().filter(m->m.task()==task && m.state().equals("REUSABLE") && resumed(m.attempt())==0)
                .max(Comparator.comparingLong(Mark::epoch)).orElse(null);
    }
    public Mark view(long id) { return marks.get(id); }
    public Mark lockMark(long id) { return view(id); }
    public void change(Mark before,Mark after,Instant now,String reason) {
        if (!marks.replace(before.id(),before,after)) throw new IllegalStateException("MARK_CONFLICT");
    }
    public Mark insertMark(Attempt a,String input,long receipt,Artifact file,boolean middle,Instant now,int limit) {
        var m = new Mark(marks.size()+1,a.task(),a.id(),a.epoch(),receipt,middle?"CP2":"CP3",input,file,
                middle?"REUSABLE":"PENDING",0,middle?0:limit,null);
        marks.put(m.id(),m);
        return m;
    }
    public long resumed(long attempt) { return resumes.getOrDefault(attempt,0L); }
    public void bindResume(Attempt a,long mark) { resumes.put(a.id(),mark); }
    public Ticket latest(long mark) {
        return grants.values().stream().filter(g->g.checkpoint()==mark).max(Comparator.comparingLong(Ticket::epoch))
                .orElseThrow();
    }
    public Ticket issue(Mark mark,long epoch,String owner,Instant now,Instant until) {
        var t = new Ticket(grants.size()+1,mark.id(),mark.task(),mark.attempt(),epoch,owner,until,"VERIFYING");
        grants.put(t.id(),t);
        return t;
    }
    public void close(Ticket t,String state,String reason,Instant now,String evidence) {
        var next = new Ticket(t.id(),t.checkpoint(),t.task(),t.attempt(),t.epoch(),t.owner(),t.until(),state);
        if (!grants.replace(t.id(),t,next)) throw new IllegalStateException("GRANT_CONFLICT");
    }
    public Long result(long task,long verification) { return results.get(verification); }
    public long accept(Task t,Mark m,Ticket ticket,Instant now) {
        long id = results.size()+1;
        if (results.putIfAbsent(ticket.id(),id)!=null) throw new IllegalStateException("DUPLICATE");
        return id;
    }
    public void history(Mark m,Ticket t,Long id,Instant now,String reason,String before,String after) {
        events.add(reason);
        if (failHistory) throw new IllegalStateException("HISTORY_FAILURE");
    }
    public synchronized List<Long> pendingChecks(int limit) {
        return marks.values().stream().filter(m->m.point().equals("CP3") && m.state().equals("PENDING"))
                .limit(limit).map(Mark::id).toList();
    }

    public synchronized List<Long> openChecks(String owner,int limit) {
        return grants.values().stream().filter(t->t.owner().equals(owner) && t.state().equals("VERIFYING")
                && time.isBefore(t.until())).limit(limit).map(Ticket::attempt).toList();
    }
}
