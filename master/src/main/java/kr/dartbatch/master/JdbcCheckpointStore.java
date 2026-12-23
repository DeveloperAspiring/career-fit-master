package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.sql.*;
import javax.sql.DataSource;
import kr.dartbatch.common.PrimaryMessage.Stage;
import kr.dartbatch.master.DispatchStore.*;
import kr.dartbatch.master.Checkpoints.*;

class JdbcCheckpointStore extends JdbcWorkerStore implements CheckpointStore {
    private static final HexFormat HEX = HexFormat.of();
    JdbcCheckpointStore(DataSource db) { super(db); }
    JdbcCheckpointStore(DataSource db,Stage stage) { super(db,stage); }

    private long key(int rows) {
        one(rows);
        return jdbc.queryForObject("SELECT LAST_INSERT_ID()",Long.class);
    }

    private final String MARK = """
            SELECT c.*,a.lease_epoch FROM dart_checkpoint c JOIN dart_refinement_attempt a ON a.id=c.attempt_id
            WHERE a.stage='%1$s' AND c.task_id=a.task_id AND
            """.formatted(stage);
    private Mark mark(ResultSet r,int n) throws SQLException {
        return new Mark(r.getLong("id"),r.getLong("task_id"),r.getLong("attempt_id"),r.getLong("lease_epoch"),
                r.getLong("receipt_id"),r.getString("point"),HEX.formatHex(r.getBytes("input_hash")),
                new Artifact(r.getString("artifact_ref"),HEX.formatHex(r.getBytes("artifact_hash")),
                        r.getString("format_version")),r.getString("state"),r.getLong("verify_failures"),
                r.getLong("verify_limit"),instant(r.getObject("next_verify_at",LocalDateTime.class)));
    }

    public Mark checkpoint(long attempt,String point) {
        return jdbc.query(MARK+"c.attempt_id=? AND c.point=? ORDER BY c.ordinal DESC LIMIT 1",
                this::mark,attempt,point).stream().findFirst().orElse(null);
    }

    public Mark latestStructure(long task) {
        return jdbc.query(MARK+"c.task_id=? AND c.point='CP2' AND c.state='REUSABLE' AND c.validated_at IS NOT NULL "
                +"AND a.resume_checkpoint_id IS NULL ORDER BY a.lease_epoch DESC,c.ordinal DESC LIMIT 1",
                this::mark,task).stream().findFirst().orElse(null);
    }

    public Mark view(long id) {
        return jdbc.query(MARK+"c.id=?",this::mark,id).stream().findFirst().orElseThrow();
    }

    public Mark lockMark(long id) {
        return jdbc.query(MARK+"c.id=? FOR UPDATE",this::mark,id).stream().findFirst().orElseThrow();
    }

    public void change(Mark old,Mark next,Instant now,String reason) {
        one(jdbc.update("""
                UPDATE dart_checkpoint SET state=?,verify_failures=?,verify_limit=?,next_verify_at=?,reason_code=?,
                validated_at=COALESCE(?,validated_at)
                WHERE id=? AND task_id=? AND attempt_id=? AND state=? AND verify_failures=? AND verify_limit=?
                """,next.state(),next.failures(),next.limit(),utc(next.retry()),reason,
                next.state().equals("ACCEPTED")?utc(now):null,old.id(),old.task(),old.attempt(),old.state(),
                old.failures(),old.limit()));
    }

    public Mark insertMark(Attempt a,String input,long receipt,Artifact file,boolean middle,Instant now,int limit) {
        long id = key(jdbc.update("""
                INSERT INTO dart_checkpoint(task_id,attempt_id,receipt_id,receipt_type,receipt_decision,point,
                ordinal,substep,input_hash,artifact_ref,artifact_hash,format_version,created_at,validated_at,
                state,verify_failures,verify_limit) VALUES (?,?,?,?,'ACCEPTED',?,?,?,?,?,?,?,?,?,?,0,?)
                """,a.task(),a.id(),receipt,middle?"CHECKPOINT":"SUBMIT",middle?"CP2":"CP3",middle?1:0,
                stage==Stage.PRIMARY ? (middle?"STRUCTURE":"EXPORT") : (middle?"CANDIDATES_READY":"SUBMIT_CANDIDATE"),
                HEX.parseHex(input),file.ref(),HEX.parseHex(file.hash()),file.format(),
                utc(now),middle?utc(now):null,middle?"REUSABLE":"PENDING",middle?0:limit));
        return lockMark(id);
    }

    public long resumed(long attempt) {
        return jdbc.queryForObject("""
                SELECT COALESCE(resume_checkpoint_id,0) FROM dart_refinement_attempt WHERE id=? AND stage='%1$s'
                """.formatted(stage),Long.class,attempt);
    }

    public void bindResume(Attempt a,long mark) {
        one(jdbc.update("""
                UPDATE dart_refinement_attempt SET resume_point='CP2',resume_checkpoint_id=?
                WHERE id=? AND stage='%1$s' AND task_id=? AND state='ASSIGNED' AND resume_checkpoint_id IS NULL
                """.formatted(stage),mark,a.id(),a.task()));
    }

    public Ticket latest(long mark) {
        return jdbc.query("""
                SELECT * FROM dart_verification_attempt WHERE checkpoint_id=? ORDER BY verify_epoch DESC LIMIT 1 FOR UPDATE
                """,(r,n)->new Ticket(r.getLong("id"),mark,r.getLong("task_id"),r.getLong("attempt_id"),
                r.getLong("verify_epoch"),r.getString("verifier_id"),instant(r.getObject("verify_until",LocalDateTime.class)),
                r.getString("state")),mark).stream().findFirst().orElseThrow();
    }

    public Ticket issue(Mark mark,long epoch,String owner,Instant now,Instant until) {
        long id = key(jdbc.update("""
                INSERT INTO dart_verification_attempt(task_id,attempt_id,checkpoint_id,point,verify_epoch,verifier_id,
                started_at,verify_until,state) VALUES (?,?,?,'CP3',?,?,?,?,'VERIFYING')
                """,mark.task(),mark.attempt(),mark.id(),epoch,owner,utc(now),utc(until)));
        return new Ticket(id,mark.id(),mark.task(),mark.attempt(),epoch,owner,until,"VERIFYING");
    }

    public void close(Ticket t,String state,String reason,Instant now,String evidence) {
        one(jdbc.update("""
                UPDATE dart_verification_attempt SET state=?,ended_at=?,reason_code=?,validation_ref=?
                WHERE id=? AND checkpoint_id=? AND task_id=? AND attempt_id=? AND verify_epoch=? AND verifier_id=?
                AND state='VERIFYING' AND (?<>'PASSED' OR verify_until>UTC_TIMESTAMP(6))
                """,state,utc(now),reason,evidence,t.id(),t.checkpoint(),t.task(),t.attempt(),t.epoch(),t.owner(),state));
    }

    public Long result(long task,long verification) {
        return jdbc.query("""
                SELECT id FROM dart_refinement_result WHERE stage='%1$s' AND task_id=? AND verification_id=?
                AND (stage='PRIMARY' OR validity='VALID') FOR UPDATE
                """.formatted(stage),(r,n)->r.getLong(1),task,verification).stream().findFirst().orElse(null);
    }

    public long accept(Task task,Mark mark,Ticket ticket,Instant now) {
        return key(jdbc.update("""
                INSERT INTO dart_refinement_result(corp_code,version_id,stage,task_id,attempt_id,verification_id,
                verification_state,result_ref,result_hash,format_version,evidence_ref,model_trace_ref,
                accepted_at,validity,validity_version,validity_changed_at)
                VALUES (?,?,'%1$s',?,?,?,'PASSED',?,?,?,?,?,?,'VALID',1,?)
                """.formatted(stage),task.input().corp(),task.input().version(),task.id(),mark.attempt(),ticket.id(),mark.file().ref(),
                HEX.parseHex(mark.file().hash()),mark.file().format(),stage==Stage.PRIMARY ? mark.file().ref()+"/reviewed-index.json" : mark.file().ref()+"#claims",
                stage==Stage.PRIMARY ? mark.file().ref()+"/model.jsonl" : mark.file().ref()+"#trace",utc(now),utc(now)));
    }

    public void history(Mark m,Ticket t,Long result,Instant now,String reason,String before,String after) {
        one(jdbc.update("""
                INSERT INTO dart_recovery_event(task_id,attempt_id,receipt_id,checkpoint_id,verification_id,
                result_id,event_type,actor_type,actor_id,recorded_at,reason_code,before_state,after_state,
                checkpoint_point,due_at)
                VALUES (?,?,?,?,?,?,'CHECKPOINT','MASTER',?,?,?,?,?,?,?)
                """,m.task(),m.attempt(),m.receipt(),m.id(),t==null?null:t.id(),result,t==null?"checkpoint":t.owner(),
                utc(now),reason,before,after,result==null?m.point():"CP4",utc(m.retry()!=null?m.retry():t==null?null:t.until())));
    }

    public List<Long> pendingChecks(int limit) {
        return jdbc.query("""
                SELECT c.id FROM dart_checkpoint c JOIN dart_refinement_task t ON t.id=c.task_id
                LEFT JOIN dart_verification_attempt v ON v.checkpoint_id=c.id AND v.open_key=1
                WHERE c.point='CP3' AND c.state='PENDING' AND t.stage='%1$s' AND t.status='RUNNING'
                AND (v.verify_until<=UTC_TIMESTAMP(6) OR c.next_verify_at<=UTC_TIMESTAMP(6) OR t.is_current=0)
                ORDER BY c.id LIMIT ?
                """.formatted(stage),(r,n)->r.getLong(1),limit);
    }

    public List<Candidate> suspectInputs(int limit) { return suspectInputs(limit,false); }

    List<Candidate> suspectInputs(int limit,boolean completed) {
        return jdbc.query("""
                SELECT t.id,COALESCE(a.id,0) FROM dart_refinement_task t
                JOIN dart_document_version v ON t.version_id=v.id
                JOIN dart_report r ON v.report_id=r.id
                JOIN dart_rule_release b ON b.id=t.release_id
                LEFT JOIN dart_refinement_attempt a ON a.task_id=t.id AND a.open_key=1 AND a.lease_epoch=t.lease_epoch
                WHERE t.stage='%1$s' AND t.is_current=1 AND %2$s
                AND (r.state<>'VALID' OR NOT (r.current_version_id <=> v.id) OR r.change_type='WITHDRAWAL'
                  OR v.rights_state<>'ALLOWED' OR v.rights_until<=UTC_TIMESTAMP(6)
                  OR v.rights_checked_at>UTC_TIMESTAMP(6) OR COALESCE(LENGTH(TRIM(v.rights_ref)),0)=0
                  OR NOT (JSON_TYPE(JSON_EXTRACT(v.rights_scope,'$.%1$s')) <=> 'BOOLEAN')
                  OR JSON_UNQUOTE(JSON_EXTRACT(v.rights_scope,'$.%1$s'))<>'true'
                  OR b.status NOT IN ('ACTIVE','RETIRED')
                  OR SUBSTRING_INDEX(SUBSTRING_INDEX(t.input_manifest_ref,':',3),':',-1)<>CAST(v.rights_version AS CHAR)
                  OR SUBSTRING_INDEX(SUBSTRING_INDEX(t.input_manifest_ref,':',4),':',-1)<>LOWER(HEX(v.content_hash))
                  OR SUBSTRING_INDEX(SUBSTRING_INDEX(t.input_manifest_ref,':',5),':',-1)<>LOWER(HEX(b.bundle_hash))
                  OR (t.stage='SECONDARY' AND (
                      NOT (JSON_EXTRACT(v.rights_scope,'$.PRIMARY') <=> CAST('true' AS JSON))
                      OR NOT EXISTS (
                        SELECT 1 FROM dart_refinement_result p
                        JOIN dart_refinement_task pt ON pt.id=p.task_id AND pt.is_current=1 AND pt.status='DONE'
                        JOIN dart_rule_release pr ON pr.id=pt.release_id AND pr.status IN ('ACTIVE','RETIRED')
                        WHERE p.id=t.input_result_id AND p.validity='VALID'
                          AND p.validity_version=t.input_validity_version AND p.stage='PRIMARY'
                          AND LOWER(HEX(p.result_hash))=SUBSTRING_INDEX(t.input_manifest_ref,':',-1)
                          AND SUBSTRING_INDEX(SUBSTRING_INDEX(pt.input_manifest_ref,':',3),':',-1)=CAST(v.rights_version AS CHAR)
                          AND SUBSTRING_INDEX(pt.input_manifest_ref,':',-1)=LOWER(HEX(pr.bundle_hash))
                      ))))
                ORDER BY t.id LIMIT ?
                """.formatted(stage,completed?"t.status='DONE'":"t.status IN ('READY','RUNNING','FAILED')"),
                (r,n)->new Candidate(r.getLong(1),r.getLong(2)),limit);
    }

    public List<Long> openChecks(String owner,int limit) {
        return jdbc.query("""
                SELECT v.attempt_id FROM dart_verification_attempt v
                JOIN dart_checkpoint c ON v.checkpoint_id=c.id
                JOIN dart_refinement_task t ON v.task_id=t.id
                WHERE t.stage='%1$s' AND t.is_current=1 AND t.status='RUNNING' AND c.state='PENDING'
                  AND v.state='VERIFYING' AND v.verify_until>UTC_TIMESTAMP(6) AND v.verifier_id=?
                ORDER BY v.verify_until,v.id LIMIT ?
                """.formatted(stage),(r,n)->r.getLong(1),owner,limit);
    }

    public boolean adjusted(long task) {
        return !jdbc.query("""
                SELECT id FROM dart_recovery_event WHERE task_id=? AND event_type='RELEASE_HOLD'
                AND allowance_scope='TASK' LIMIT 1
                """,(r,n)->r.getLong(1),task).isEmpty();
    }

    public Recovery.Approval approval(UUID action) {
        return jdbc.query("""
                SELECT approved_by,task_id,state_version,allowance_scope,extra_attempts,evidence_ref
                FROM dart_recovery_event WHERE event_type='RELEASE_HOLD' AND action_id=? FOR UPDATE
                """,(r,n)->new Recovery.Approval(action,r.getString(1),r.getLong(2),r.getLong(3)-1,
                Recovery.Scope.valueOf(r.getString(4)),r.getLong(5),r.getString(6)),action.toString())
                .stream().findFirst().orElse(null);
    }

    public long attemptId(long task,long epoch) {
        return jdbc.query("""
                SELECT id FROM dart_refinement_attempt WHERE stage='%1$s' AND task_id=? AND lease_epoch=?
                """.formatted(stage),(r,n)->r.getLong(1),task,epoch).stream().findFirst().orElse(0L);
    }

    public void release(Task task,Task next,Attempt a,Recovery.Approval request,Ticket ticket,Instant now) {
        one(jdbc.update("""
                UPDATE dart_refinement_task SET status=?,state_version=?,failure_limit=?,changed_at=?,reason_code='RELEASE_HOLD'
                WHERE id=? AND stage='%1$s' AND status='HELD' AND is_current=1 AND state_version=? AND lease_epoch=?
                """.formatted(stage),next.status(),next.revision(),next.input().limit(),utc(now),task.id(),task.revision(),task.epoch()));
        one(jdbc.update("""
                INSERT INTO dart_recovery_event(task_id,state_version,attempt_id,checkpoint_id,verification_id,
                  event_type,actor_type,actor_id,recorded_at,reason_code,before_state,after_state,evidence_ref,action_id,
                  approved_by,allowance_scope,extra_attempts)
                VALUES (?,?,?,?,?,'RELEASE_HOLD','OPERATOR',?,?,'APPROVED_RETRY','HELD',?,?,?,?,?,?)
                """,task.id(),next.revision(),a.id(),ticket==null?null:ticket.checkpoint(),ticket==null?null:ticket.id(),
                request.operator(),utc(now),next.status(),request.evidence(),request.id().toString(),
                request.operator(),request.scope().name(),request.extra()));
    }
}
