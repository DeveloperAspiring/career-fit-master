package kr.dartbatch.master;

import java.util.Set;
import static kr.dartbatch.master.JdbcWorkerStore.one;

/** Runs inside the caller's existing transaction. Never suspend the parent lock. */
final class SecondaryRevocation {
    private SecondaryRevocation() {}

    static void cascade(JdbcDispatchStore db,long parent,String reason,String destination) {
        var ids=db.jdbc.queryForList("""
                SELECT id FROM dart_refinement_task WHERE stage='SECONDARY' AND input_result_id=?
                AND is_current=1 ORDER BY id FOR UPDATE
                """,Long.class,parent);
        for(long id:ids) retire(db,db.lockTask(id),reason,destination);
    }

    static void retire(JdbcDispatchStore db,DispatchStore.Task task,String reason,String destination) {
        var now=db.now();
        long id=db.attemptId(task.id(),task.epoch());
        var attempt=id==0?null:db.lockAttempt(id);
        if(attempt!=null) {
            var cp=db.checkpoint(id,"CP3");
            if(cp!=null && Set.of("PENDING","HELD").contains(cp.state())) {
                var ticket=db.latest(cp.id());
                if(ticket!=null && ticket.state().equals("VERIFYING"))
                    db.close(ticket,"REVOKED",reason,now,null);
                db.change(cp,cp.status("INVALID",cp.failures(),null),now,reason);
                db.history(cp,ticket,null,now,reason,cp.state(),"INVALID");
            }
            if(attempt.owned() || attempt.state().equals("VERIFYING"))
                db.saveAttempt(attempt,attempt.stop("REVOKED"),now,reason);
        }
        for(long checkpoint:db.jdbc.queryForList("""
                SELECT id FROM dart_checkpoint WHERE task_id=? AND point='CP2' AND state='REUSABLE'
                ORDER BY id FOR UPDATE
                """,Long.class,task.id())) {
            var cp=db.lockMark(checkpoint);
            db.change(cp,cp.status("INVALID",cp.failures(),null),now,reason);
            db.history(cp,null,null,now,reason,cp.state(),"INVALID");
        }
        if(task.status().equals("DONE")) {
            var results=db.jdbc.query("""
                    SELECT id,validity_version FROM dart_refinement_result
                    WHERE stage='SECONDARY' AND task_id=? AND validity='VALID' FOR UPDATE
                    """,(r,n)->new long[]{r.getLong(1),r.getLong(2)},task.id());
            for(var row:results)
                if(!ResultAccess.blockLocked(db.jdbc,row[0],row[1],reason,destination,"SECONDARY"))
                    throw new IllegalStateException("RESULT_CHANGED");
        }
        var next=task.transition(task.status().equals("DONE")?"DONE":"HELD",task.epoch(),task.failures(),null);
        db.saveTask(task,next,now,reason);
        one(db.jdbc.update("UPDATE dart_refinement_task SET is_current=0 WHERE id=? AND is_current=1",task.id()));
        db.audit(next,attempt,null,now,reason,task.status(),next.status(),true);
    }
}
