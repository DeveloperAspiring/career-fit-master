package kr.dartbatch.master;

import java.util.*;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;

/** Re-read under the same lock order as PRIMARY adoption. Never cache authorization. */
public final class ResultAccess {
    public record Snapshot(String corp, String receipt, long version, long result, long validity,
                           String inputHash, String artifactHash) {}
    public record Notice(long request, long result, long version, String destination) {
        public boolean newerThan(long lastApplied) { return version > lastApplied; }
    }
    public interface Receiver {
        // Deduplicate requests and atomically compare per-result versions. ACK stale notices without applying.
        boolean block(Notice notice);
    }

    private final JdbcDispatchStore db;
    private final JdbcTemplate sql;
    public ResultAccess(DataSource source) {
        this(source,kr.dartbatch.common.PrimaryMessage.Stage.PRIMARY);
    }
    ResultAccess(DataSource source,kr.dartbatch.common.PrimaryMessage.Stage stage) {
        db = new JdbcDispatchStore(source,stage);
        sql = db.jdbc;
    }

    public Optional<Snapshot> current(long task) {
        return db.atomic(() -> {
            var route = db.route(task);
            if (route == null) return Optional.empty();
            var source = db.lockSource(route.version(), route.release());
            var t = db.lockTask(task);
            if (source == null || t == null || !t.current() || !"DONE".equals(t.status())
                    || !t.hash().equals(t.input().fingerprint()) || !source.valid(t.input(),db.now()))
                return Optional.empty();
            return sql.query("""
                    SELECT r.id,r.validity_version,r.result_hash,d.receipt_no
                    FROM dart_refinement_result r JOIN dart_document_version v ON v.id=r.version_id
                    JOIN dart_report d ON d.id=v.report_id AND d.current_version_id=v.id
                    WHERE r.stage=? AND r.task_id=? AND r.validity='VALID'
                    AND r.corp_code=? AND r.version_id=? FOR UPDATE
                    """,(rs,n)->new Snapshot(t.input().corp(),rs.getString(4),t.input().version(),
                    rs.getLong(1),rs.getLong(2),t.hash(),HexFormat.of().formatHex(rs.getBytes(3))),
                    db.stage.name(),task,t.input().corp(),t.input().version()).stream().findFirst();
        });
    }

    /** Compare-and-set prevents a delayed withdrawal from affecting a later validity generation. */
    public boolean block(long id,long expected,String reason,String destination) {
        if (id<=0 || expected<=0 || !reason.matches("[A-Z0-9_]{1,64}")
                || !destination.matches("[A-Za-z0-9_.-]{1,64}")) throw new IllegalArgumentException();
        return db.atomic(() -> {
            if (!blockLocked(sql,id,expected,reason,destination,"PRIMARY")) return false;
            SecondaryRevocation.cascade(new JdbcDispatchStore(sql.getDataSource(),
                    kr.dartbatch.common.PrimaryMessage.Stage.SECONDARY),id,reason,destination);
            return true;
        });
    }

    static boolean blockLocked(JdbcTemplate sql,long id,long expected,String reason,String destination,String stage) {
        if (sql.update("""
                UPDATE dart_refinement_result SET validity='BLOCKED',validity_version=validity_version+1,
                validity_changed_at=UTC_TIMESTAMP(6),reason_code=?
                WHERE id=? AND validity_version=? AND validity='VALID' AND stage=?
                """,reason,id,expected,stage)==0) return false;
        JdbcWorkerStore.one(sql.update("""
                INSERT INTO dart_recovery_event(task_id,attempt_id,result_id,event_type,actor_type,actor_id,
                recorded_at,reason_code,before_state,after_state,target_kind,target_id,target_version,
                operation,destination,due_at)
                SELECT task_id,attempt_id,id,'NOTIFY_REQUIRED','MASTER','results',UTC_TIMESTAMP(6),?,
                'VALID','BLOCKED','RESULT',id,validity_version,'BLOCK',?,UTC_TIMESTAMP(6)
                FROM dart_refinement_result WHERE id=?
                """,reason,destination,id));
        return true;
    }

    public int deliver(int limit,Receiver receiver) {
        if (limit<1 || limit>1000) throw new IllegalArgumentException();
        var pending=sql.query("""
                SELECT id,target_id,target_version,destination FROM dart_recovery_event e
                WHERE e.event_type='NOTIFY_REQUIRED' AND e.target_kind='RESULT' AND e.operation='BLOCK'
                AND e.due_at<=UTC_TIMESTAMP(6) AND NOT EXISTS
                (SELECT 1 FROM dart_recovery_event a WHERE a.cause_event_id=e.id AND a.ack_key=1)
                ORDER BY due_at,id LIMIT ?
                """,(rs,n)->new Notice(rs.getLong(1),rs.getLong(2),rs.getLong(3),rs.getString(4)),limit);
        int sent=0;
        for (Notice notice : pending) {
            boolean ack;
            try { ack=receiver.block(notice); } catch (RuntimeException unavailable) { ack=false; }
            boolean accepted=ack;
            if (db.atomic(() -> {
                sql.queryForObject("SELECT id FROM dart_recovery_event WHERE id=? FOR UPDATE",Long.class,notice.request());
                if (!sql.queryForList("SELECT id FROM dart_recovery_event WHERE cause_event_id=? AND ack_key=1",
                        Long.class,notice.request()).isEmpty()) return false;
                JdbcWorkerStore.one(sql.update("""
                        INSERT INTO dart_recovery_event(event_type,actor_type,actor_id,recorded_at,reason_code,cause_event_id)
                        VALUES (?,'MASTER','results',UTC_TIMESTAMP(6),?,?)
                        """,accepted?"NOTIFY_ACK":"NOTIFY_FAILED",accepted?"ACK":"UNCONFIRMED",notice.request()));
                if (!accepted) sql.update("""
                        UPDATE dart_recovery_event SET due_at=DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 30 SECOND)
                        WHERE id=?
                        """,notice.request());
                return accepted;
            })) sent++;
        }
        return sent;
    }
}
