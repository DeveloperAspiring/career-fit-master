package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import kr.dartbatch.master.DispatchStore.*;
import kr.dartbatch.master.Checkpoints.*;

interface CheckpointStore {
    record Mark(long id, long task, long attempt, long epoch, long receipt, String point, String input,
                Artifact file, String state, long failures, long limit, Instant retry) {
        Mark status(String next, long count, Instant at) {
            return new Mark(id,task,attempt,epoch,receipt,point,input,file,next,count,limit,at);
        }
        boolean reusable(Task t, long epoch) {
            return task == t.id() && this.epoch < epoch && point.equals("CP2") && state.equals("REUSABLE")
                    && t.hash().equals(input) && file.format().equals(t.input().format(true));
        }
    }

    Mark checkpoint(long attempt, String point);
    Mark latestStructure(long task);
    Mark view(long id);
    Mark lockMark(long id);
    void change(Mark before, Mark after, Instant now, String reason);
    Mark insertMark(Attempt attempt, String input, long receipt, Artifact file, boolean structure, Instant now, int limit);
    long resumed(long attempt);
    void bindResume(Attempt a, long mark);
    Ticket latest(long mark);
    Ticket issue(Mark mark, long epoch, String owner, Instant now, Instant until);
    void close(Ticket ticket, String state, String reason, Instant now, String evidence);
    Long result(long task, long verification);
    long accept(Task t, Mark mark, Ticket ticket, Instant now);
    void history(Mark mark, Ticket ticket, Long result, Instant now, String reason, String before, String after);
    List<Long> pendingChecks(int limit);
    List<Candidate> suspectInputs(int limit);
    List<Long> openChecks(String owner,int limit);
    boolean adjusted(long task);
    Recovery.Approval approval(UUID action);
    long attemptId(long task,long epoch);
    void release(Task task,Task next,Attempt a,Recovery.Approval request,Ticket ticket,Instant now);
}
