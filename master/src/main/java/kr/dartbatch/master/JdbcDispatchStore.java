package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.sql.ResultSet;
import java.sql.SQLException;
import javax.sql.DataSource;
import kr.dartbatch.common.PrimaryMessage.Stage;
import kr.dartbatch.master.PrimaryDispatcher.Input;

final class JdbcDispatchStore extends JdbcCheckpointStore implements DispatchStore {
    private static final HexFormat HEX = HexFormat.of();
    JdbcDispatchStore(DataSource source) { super(source); }
    JdbcDispatchStore(DataSource source,Stage stage) { super(source,stage); }
    public Stage stage() { return stage; }

    private static Instant time(ResultSet row, String column) throws SQLException {
        return instant(row.getObject(column, LocalDateTime.class));
    }

    @Override
    public Route route(long task) {
        return jdbc.query("""
                SELECT version_id,release_id FROM dart_refinement_task WHERE id=? AND stage='%1$s'
                """.formatted(stage), (rs, n) -> new Route(rs.getLong(1), rs.getLong(2)), task).stream().findFirst().orElse(null);
    }

    @Override
    public Source lockSource(long version, long release) {
        var source = jdbc.query("""
                SELECT v.corp_code,v.rights_version,v.content_hash,v.rights_checked_at,v.rights_until,
                  (r.state='VALID' AND r.current_version_id=v.id AND r.change_type<>'WITHDRAWAL'
                   AND v.rights_state='ALLOWED' AND LENGTH(TRIM(v.rights_ref))>0
                   AND JSON_TYPE(JSON_EXTRACT(v.rights_scope,'$.%1$s'))='BOOLEAN'
                   AND JSON_UNQUOTE(JSON_EXTRACT(v.rights_scope,'$.%1$s'))='true') AS eligible
                FROM dart_document_version v JOIN dart_report r ON r.id=v.report_id AND r.corp_code=v.corp_code
                WHERE v.id=? FOR UPDATE
                """.formatted(stage), (rs,n) -> new Source(rs.getString(1), rs.getLong(2), HEX.formatHex(rs.getBytes(3)),
                "", rs.getBoolean("eligible"), time(rs,"rights_checked_at"), time(rs,"rights_until"), false), version)
                .stream().findFirst().orElse(null);
        if (source == null) return null;
        // Lock the current PRIMARY result before any dependent task, including for CP4.
        var parent = stage==Stage.PRIMARY ? null : jdbc.query("""
                SELECT p.id,p.validity_version,p.result_hash FROM dart_refinement_task t
                JOIN dart_refinement_result p ON p.task_id=t.id AND p.version_id=t.version_id AND p.corp_code=t.corp_code
                JOIN dart_rule_release b ON b.id=t.release_id AND b.stage='PRIMARY'
                JOIN dart_document_version v ON v.id=t.version_id
                WHERE t.version_id=? AND t.stage='PRIMARY' AND t.status='DONE' AND t.is_current=1
                AND p.stage='PRIMARY' AND p.validity='VALID' AND p.verification_state='PASSED'
                AND JSON_TYPE(JSON_EXTRACT(v.rights_scope,'$.PRIMARY'))='BOOLEAN'
                AND JSON_UNQUOTE(JSON_EXTRACT(v.rights_scope,'$.PRIMARY'))='true'
                AND b.status IN ('ACTIVE','RETIRED')
                AND SUBSTRING_INDEX(SUBSTRING_INDEX(t.input_manifest_ref,':',3),':',-1)=CAST(v.rights_version AS CHAR)
                AND SUBSTRING_INDEX(SUBSTRING_INDEX(t.input_manifest_ref,':',4),':',-1)=LOWER(HEX(v.content_hash))
                AND SUBSTRING_INDEX(t.input_manifest_ref,':',-1)=LOWER(HEX(b.bundle_hash))
                FOR UPDATE
                """,(rs,n)->new PrimaryDispatcher.Parent(rs.getLong(1),rs.getLong(2),HEX.formatHex(rs.getBytes(3))),
                version).stream().findFirst().orElse(null);
        if (stage==Stage.SECONDARY && parent==null) return null;
        return jdbc.query("""
                SELECT bundle_hash,status FROM dart_rule_release WHERE id=? AND stage='%1$s' FOR SHARE
                """.formatted(stage), (rs,n) -> new Source(source.corp(), source.rights(), source.content(), HEX.formatHex(rs.getBytes(1)),
                source.eligible() && Set.of("ACTIVE","RETIRED").contains(rs.getString(2)), source.checked(),
                source.until(), "RETIRED".equals(rs.getString(2)),parent), release)
                .stream().findFirst().orElse(null);
    }

    private Task task(ResultSet rs, int row) throws SQLException {
        String[] ref = rs.getString("input_manifest_ref").split(":", -1);
        if (ref.length != (stage==Stage.PRIMARY ? 5 : 6)) throw new IllegalStateException("INVALID_REFERENCE");
        var input = new Input(rs.getString("corp_code"), rs.getLong("version_id"), ref[3],
                Long.parseLong(ref[2]), rs.getLong("release_id"), ref[4], rs.getString("policy_version"),
                UUID.fromString(ref[0]), ref[1], rs.getLong("failure_limit"),
                stage==Stage.PRIMARY ? null : new PrimaryDispatcher.Parent(rs.getLong("input_result_id"),
                        rs.getLong("input_validity_version"), ref[5]));
        return new Task(rs.getLong("id"), input, HEX.formatHex(rs.getBytes("input_hash")),
                rs.getBoolean("is_current"), rs.getString("status"), rs.getLong("state_version"),
                rs.getLong("lease_epoch"), rs.getLong("failure_count"), time(rs,"next_retry_at"));
    }

    @Override
    public Task findInput(long version, String hash) {
        var rows = jdbc.query("""
                SELECT * FROM dart_refinement_task WHERE stage='%1$s' AND version_id=?
                AND (input_hash=? OR is_current=1) FOR UPDATE
                """.formatted(stage), this::task, version, HEX.parseHex(hash));
        if (rows.size() > 1) throw new IllegalStateException("INPUT_CONFLICT");
        return rows.isEmpty() ? null : rows.getFirst();
    }

    @Override
    public Task lockTask(long task) {
        return jdbc.query("""
                SELECT * FROM dart_refinement_task WHERE stage='%1$s' AND id=? FOR UPDATE
                """.formatted(stage), this::task, task).stream().findFirst().orElse(null);
    }

    @Override
    public Attempt lockAttempt(long id) {
        return jdbc.query("""
                SELECT * FROM dart_refinement_attempt WHERE id=? AND stage='%1$s' FOR UPDATE
                """.formatted(stage), (rs,n) -> new Attempt(id, rs.getLong("task_id"), rs.getLong("worker_id"),
                rs.getLong("lease_epoch"), rs.getString("state"), time(rs,"assigned_at"), time(rs,"accept_by"),
                time(rs,"accepted_at"), time(rs,"lease_until"), rs.getLong("progress_seq"), rs.getString("substep"),
                time(rs,"progress_at"), time(rs,"progress_due_at"), time(rs,"run_until")), id)
                .stream().findFirst().orElse(null);
    }

    @Override
    public Candidate active(long worker) {
        return jdbc.query("""
                SELECT task_id,id FROM dart_refinement_attempt WHERE stage='%1$s'
                AND worker_id=? AND state IN ('ASSIGNED','EXECUTING') ORDER BY id LIMIT 1
                """.formatted(stage), (rs,n) -> new Candidate(rs.getLong(1), rs.getLong(2)), worker).stream().findFirst().orElse(null);
    }

    @Override
    public List<Candidate> pending(int limit) {
        return jdbc.query("""
                SELECT id FROM dart_refinement_task WHERE stage='%1$s' AND is_current=1
                AND (status='READY' OR (status='FAILED' AND next_retry_at<=UTC_TIMESTAMP(6)))
                ORDER BY changed_at,id LIMIT ?
                """.formatted(stage), (rs,n) -> new Candidate(rs.getLong(1), 0), limit);
    }

    @Override
    public List<Candidate> expired(int limit) {
        return jdbc.query("""
                SELECT a.task_id,a.id FROM dart_refinement_attempt a JOIN dart_refinement_task t ON t.id=a.task_id
                WHERE a.stage='%1$s' AND a.state IN ('ASSIGNED','EXECUTING')
                AND (t.is_current=0 OR (a.state='ASSIGNED' AND LEAST(a.accept_by,a.lease_until)<=UTC_TIMESTAMP(6))
                OR (a.state='EXECUTING' AND LEAST(a.lease_until,a.progress_due_at,a.run_until)<=UTC_TIMESTAMP(6)))
                ORDER BY a.id LIMIT ?
                """.formatted(stage), (rs,n) -> new Candidate(rs.getLong(1), rs.getLong(2)), limit);
    }

    // Only immediately after a single successful INSERT on this transaction's bound connection.
    private long inserted(int rows) {
        one(rows);
        return jdbc.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
    }

    @Override
    public long insertTask(Input input, String hash, Instant now) {
        if (input.parent()!=null) {
            return inserted(jdbc.update("""
                    INSERT INTO dart_refinement_task
                    (corp_code,version_id,stage,input_hash,input_manifest_ref,release_id,policy_version,
                    input_stage,input_result_id,input_validity_version,status,state_version,changed_at,
                    is_current,lease_epoch,failure_count,failure_limit)
                    VALUES (?,?,'SECONDARY',?,?,?,?,'PRIMARY',?,?,'READY',1,?,1,0,0,?)
                    """,input.corp(),input.version(),HEX.parseHex(hash),input.reference(),input.release(),
                    input.policy(),input.parent().result(),input.parent().validity(),utc(now),input.limit()));
        }
        return inserted(jdbc.update("""
                INSERT INTO dart_refinement_task
                (corp_code,version_id,stage,input_hash,input_manifest_ref,release_id,policy_version,
                 status,state_version,changed_at,is_current,lease_epoch,failure_count,failure_limit)
                VALUES (?,?,'%1$s',?,?,?,?,'READY',1,?,1,0,0,?)
                """.formatted(stage), input.corp(), input.version(), HEX.parseHex(hash), input.reference(),
                input.release(), input.policy(), utc(now), input.limit()));
    }

    @Override
    public long insertAttempt(Task task, long worker, Instant now, Instant accept, Instant lease) {
        return inserted(jdbc.update("""
                INSERT INTO dart_refinement_attempt
                (task_id,stage,worker_id,lease_epoch,state,assigned_at,accept_by,lease_until,progress_seq)
                VALUES (?,'%1$s',?,?,'ASSIGNED',?,?,?,0)
                """.formatted(stage), task.id(), worker, task.epoch(), utc(now), utc(accept), utc(lease)));
    }

    @Override
    public void saveTask(Task before, Task after, Instant now, String reason) {
        one(jdbc.update("""
                UPDATE dart_refinement_task SET status=?,state_version=?,changed_at=?,reason_code=?,
                lease_epoch=?,failure_count=?,next_retry_at=?
                WHERE id=? AND stage='%1$s' AND is_current=1 AND status=? AND state_version=? AND lease_epoch=?
                """.formatted(stage), after.status(), after.revision(), utc(now), reason, after.epoch(), after.failures(),
                utc(after.retry()), before.id(), before.status(), before.revision(), before.epoch()));
    }

    @Override
    public void saveAttempt(Attempt before, Attempt after, Instant now, String reason) {
        one(jdbc.update("""
                UPDATE dart_refinement_attempt SET state=?,accepted_at=?,started_at=?,lease_until=?,progress_seq=?,
                substep=?,progress_at=?,progress_due_at=?,run_until=?,ended_at=?,reason_code=?
                WHERE id=? AND stage='%1$s' AND task_id=? AND worker_id=? AND lease_epoch=? AND state=? AND progress_seq=?
                """.formatted(stage), after.state(), utc(after.accepted()), utc(after.accepted()), utc(after.lease()), after.seq(),
                after.step(), utc(after.progress()), utc(after.due()), utc(after.end()), after.owned() || after.state().equals("VERIFYING") ? null : utc(now),
                reason, before.id(), before.task(), before.worker(), before.epoch(), before.state(), before.seq()));
    }

    @Override
    public Receipt receipt(long worker, String message) {
        return jdbc.query("""
                SELECT payload_hash,decision FROM dart_worker_receipt WHERE worker_id=? AND message_id=? FOR UPDATE
                """, (rs,n) -> new Receipt(HEX.formatHex(rs.getBytes(1)), rs.getString(2)), worker, message)
                .stream().findFirst().orElse(null);
    }

    @Override
    public long receive(Attempt a, String message, String kind, Receipt value, Instant now, String reason) {
        return inserted(jdbc.update("""
                INSERT INTO dart_worker_receipt
                (attempt_id,worker_id,lease_epoch,message_id,message_type,payload_hash,received_at,decision,decided_at,reason_code)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                """, a.id(), a.worker(), a.epoch(), message, kind, HEX.parseHex(value.hash()), utc(now),
                value.decision(), utc(now), reason));
    }

    @Override
    public void audit(Task task, Attempt a, Long receipt, Instant now, String reason,
                      String before, String after, boolean transition) {
        one(jdbc.update("""
                INSERT INTO dart_recovery_event
                (task_id,state_version,attempt_id,worker_id,receipt_id,event_type,actor_type,actor_id,
                 recorded_at,reason_code,before_state,after_state,checkpoint_point,due_at,observed_at,observed_progress)
                VALUES (?,?,?,?,?,?,'MASTER','dispatch',?,?,?,?,?,?,?,?)
                """, task.id(), transition ? task.revision() : null, a == null ? null : a.id(),
                a == null ? null : a.worker(), receipt, transition ? "TASK_STATE" : "ATTEMPT_STATE",
                utc(now), reason, before, after, reason.equals("CP0") || reason.equals("CP1") ? reason : null,
                a == null ? null : utc(a.deadline()),
                utc(now), a == null ? null : a.seq()));
    }
}
