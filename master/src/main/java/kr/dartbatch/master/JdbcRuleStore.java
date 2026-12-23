package kr.dartbatch.master;

import java.util.HexFormat;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.jdbc.core.RowMapper;

final class JdbcRuleStore extends JdbcWorkerStore implements RuleStore {
    private static final HexFormat HEX = HexFormat.of();
    private static final RowMapper<Proposal> ROW = (rs,n) -> new Proposal(rs.getLong("id"),
            rs.getLong("attempt_id"), HEX.formatHex(rs.getBytes("rule_hash")),
            rs.getString("evidence_ref"),rs.getString("status"),rs.getString("reviewed_by"));

    JdbcRuleStore(DataSource db) { super(db); }

    private long inserted(int rows) {
        one(rows);
        return jdbc.queryForObject("SELECT LAST_INSERT_ID()", Long.class);
    }

    @Override
    public boolean submitted(long attempt, String evidence) {
        return !jdbc.query("""
                SELECT c.id FROM dart_checkpoint c
                JOIN dart_refinement_attempt a ON a.id=c.attempt_id AND a.task_id=c.task_id
                JOIN dart_refinement_task t ON t.id=c.task_id AND t.input_hash=c.input_hash
                WHERE a.stage='PRIMARY' AND a.id=? AND c.point='CP3' AND c.receipt_type='SUBMIT'
                AND c.receipt_decision='ACCEPTED' AND c.state IN ('PENDING','ACCEPTED')
                AND c.artifact_hash=? AND t.is_current=1 AND a.lease_epoch=t.lease_epoch
                AND a.state IN ('VERIFYING','SUCCEEDED') FOR UPDATE
                """, (rs,n) -> rs.getLong("id"), attempt, HEX.parseHex(evidence)).isEmpty();
    }

    @Override
    public boolean verified(long attempt, String evidence) {
        return !jdbc.query("""
                SELECT c.id FROM dart_checkpoint c
                JOIN dart_refinement_attempt a ON a.id=c.attempt_id AND a.task_id=c.task_id
                JOIN dart_refinement_task t ON t.id=c.task_id AND t.input_hash=c.input_hash
                JOIN dart_refinement_result r ON r.attempt_id=c.attempt_id AND r.task_id=c.task_id
                WHERE a.stage='PRIMARY' AND a.id=? AND c.point='CP3' AND c.state='ACCEPTED'
                AND c.artifact_hash=? AND t.is_current=1 AND t.status='DONE' AND a.state='SUCCEEDED'
                AND r.validity='VALID' AND r.stage='PRIMARY' AND r.verification_state='PASSED' FOR SHARE
                """, (rs,n) -> rs.getLong(1),attempt,HEX.parseHex(evidence)).isEmpty();
    }

    @Override
    public Proposal find(long attempt, String hash) {
        return jdbc.query("""
                SELECT * FROM dart_rule_proposal WHERE stage='PRIMARY' AND attempt_id=? AND rule_hash=? FOR UPDATE
                """, ROW, attempt, HEX.parseHex(hash)).stream().findFirst().orElse(null);
    }

    @Override
    public long insert(long attempt, String hash, String evidence) {
        return inserted(jdbc.update("""
                INSERT INTO dart_rule_proposal(stage,attempt_id,rule_hash,evidence_ref,rule_ref,status,created_at)
                VALUES ('PRIMARY',?,?,?,?,'PENDING',UTC_TIMESTAMP(6))
                """,attempt,HEX.parseHex(hash),evidence,hash));
    }

    @Override
    public Proposal proposal(long id, boolean lock) {
        return jdbc.query("SELECT * FROM dart_rule_proposal WHERE stage='PRIMARY' AND id=?"
                + (lock ? " FOR UPDATE" : ""), ROW, id).stream().findFirst().orElseThrow();
    }

    @Override
    public void decide(Proposal p, String status, String reviewer) {
        one(jdbc.update("""
                UPDATE dart_rule_proposal SET status=?,reviewed_at=UTC_TIMESTAMP(6),reviewed_by=?
                WHERE stage='PRIMARY' AND id=? AND status=?
                """,status,reviewer,p.id(),p.status()));
    }

    @Override
    public Release active() {
        var active = jdbc.query("""
                SELECT id,bundle_hash FROM dart_rule_release WHERE stage='PRIMARY' AND active_key=1 FOR UPDATE
                """, (rs,n) -> new Release(rs.getLong(1),HEX.formatHex(rs.getBytes(2)),List.of()));
        if (active.isEmpty()) return new Release(0,"",List.of());
        var r = active.getFirst();
        var ids = jdbc.query("""
                SELECT proposal_id FROM dart_rule_release_item WHERE stage='PRIMARY' AND release_id=? ORDER BY position
                """, (rs,n) -> rs.getLong(1),r.id());
        return new Release(r.id(),r.hash(),ids);
    }

    @Override
    public long replace(long expected, String hash, String proof, List<Long> ids) {
        if (expected != 0) one(jdbc.update("""
                UPDATE dart_rule_release SET status='RETIRED'
                WHERE stage='PRIMARY' AND status='ACTIVE' AND id=?
                """, expected));
        long id = inserted(jdbc.update("""
                INSERT INTO dart_rule_release(stage,bundle_hash,bundle_ref,status,created_at,released_at)
                VALUES ('PRIMARY',?,?,'ACTIVE',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                """, HEX.parseHex(hash),hash + ":" + proof));
        for (int i = 0; i < ids.size(); i++) one(jdbc.update("""
                INSERT INTO dart_rule_release_item(release_id,proposal_id,stage,position) VALUES (?,?,'PRIMARY',?)
                """,id,ids.get(i),i+1));
        return id;
    }
}
