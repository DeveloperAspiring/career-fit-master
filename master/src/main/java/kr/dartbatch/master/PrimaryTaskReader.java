package kr.dartbatch.master;

import java.util.Optional;
import javax.sql.DataSource;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Diagnostic snapshot only. It does not grant ownership or lock a row. */
public final class PrimaryTaskReader {
    public record Snapshot(long id, String status, long stateVersion, long leaseEpoch) {}

    private final JdbcClient jdbc;

    public PrimaryTaskReader(DataSource source) {
        jdbc = JdbcClient.create(source);
    }

    public Optional<Snapshot> find(long id) {
        if (id < 1) {
            throw new IllegalArgumentException("Expected a positive identifier");
        }
        return jdbc.sql("SELECT id, status, state_version, lease_epoch FROM dart_refinement_task WHERE id = ? AND stage = 'PRIMARY'")
                .param(id)
                .query((rs, row) -> new Snapshot(rs.getLong("id"), rs.getString("status"),
                        rs.getLong("state_version"), rs.getLong("lease_epoch")))
                .optional();
    }
}
