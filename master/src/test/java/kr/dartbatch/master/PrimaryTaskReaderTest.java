package kr.dartbatch.master;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class PrimaryTaskReaderTest {
    private final DataSource dataSource = mock(DataSource.class);
    private final PrimaryTaskReader reader = new PrimaryTaskReader(dataSource);

    @Test
    void bindsIdMapsRowAndClosesResources() throws Exception {
        var connection = mock(Connection.class);
        var statement = mock(PreparedStatement.class);
        var rs = mock(ResultSet.class);
        when(dataSource.getConnection()).thenReturn(connection);
        when(connection.prepareStatement("SELECT id, status, state_version, lease_epoch FROM dart_refinement_task WHERE id = ? AND stage = 'PRIMARY'")).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getLong("id")).thenReturn(42L);
        when(rs.getString("status")).thenReturn("HELD");
        when(rs.getLong("state_version")).thenReturn(8L);
        when(rs.getLong("lease_epoch")).thenReturn(3L);
        assertThat(reader.find(42)).contains(new PrimaryTaskReader.Snapshot(42, "HELD", 8, 3));
        verify(statement).setObject(1, 42L);
        verify(rs).close();
        verify(statement).close();
        verify(connection).close();
        assertThat(reader.find(43)).isEmpty();
    }

    @Test
    void rejectsInvalidKeyWithoutOpeningAConnection() {
        assertThatIllegalArgumentException().isThrownBy(() -> reader.find(0));
        verifyNoInteractions(dataSource);
    }

    @Test
    void doesNotTreatConnectionFailureAsMissing() throws Exception {
        when(dataSource.getConnection()).thenThrow(new SQLException("offline"));
        assertThatThrownBy(() -> reader.find(1)).isInstanceOf(DataAccessException.class);
    }
}
