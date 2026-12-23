package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.sql.*;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.UncategorizedSQLException;
import kr.dartbatch.master.DispatchStore.*;
import kr.dartbatch.master.PrimaryDispatcher.Input;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class JdbcDispatchStoreTest {
    final DataSource db = mock(DataSource.class);
    final Connection connection = mock(Connection.class);
    final JdbcDispatchStore store = new JdbcDispatchStore(db);

    private PreparedStatement prepared() throws SQLException {
        var statement = mock(PreparedStatement.class);
        var metadata = mock(DatabaseMetaData.class);
        var params = mock(ParameterMetaData.class);
        when(metadata.getDatabaseProductName()).thenReturn("MySQL");
        when(metadata.getDriverName()).thenReturn("MySQL Connector/J");
        when(connection.getMetaData()).thenReturn(metadata);
        when(statement.getConnection()).thenReturn(connection);
        when(statement.getParameterMetaData()).thenReturn(params);
        return statement;
    }

    @Test
    void releaseBindsExactScopeAndVersionAndRollsBackOnAuditLoss() throws Exception {
        when(db.getConnection()).thenReturn(connection);
        var taskUpdate=prepared();
        var event=prepared();
        when(connection.prepareStatement(contains("UPDATE dart_refinement_task"))).thenReturn(taskUpdate);
        when(connection.prepareStatement(contains("INSERT INTO dart_recovery_event"))).thenReturn(event);
        when(taskUpdate.executeUpdate()).thenReturn(1);
        var request=new Recovery.Approval(UUID.randomUUID(),"operator",2,5,Recovery.Scope.TASK,3,"d".repeat(64));
        var input=new Input("12345678",2,"0".repeat(64),3,4,"a".repeat(64),"p1",UUID.randomUUID(),"b".repeat(64),4);
        var held=new Task(2,input,input.fingerprint(),true,"HELD",5,1,1,null);
        var run=new Attempt(3,2,1,1,"REPORTED_ERROR",Instant.EPOCH,Instant.EPOCH.plusSeconds(1),
                null,Instant.EPOCH.plusSeconds(2),0,null,null,null,null);
        assertThatThrownBy(()->store.atomic(()->{
            store.release(held,held.transition("READY",1,1,null),run,request,null,Instant.EPOCH);
            return 1;
        })).hasMessage("STATE_CONFLICT");
        verify(taskUpdate).setObject(6,5L);
        verify(event).setString(10,request.id().toString());
        verify(event).setString(12,"TASK");
        verify(event).setObject(13,3L);
        verify(connection).rollback();
        verify(connection,never()).commit();
    }

    @Test
    void verifyingNeverClosesWorkerRowAndGrantIsFenced() throws Exception {
        when(db.getConnection()).thenReturn(connection);
        var handoff=prepared();
        var close=prepared();
        var history=prepared();
        when(connection.prepareStatement(contains("UPDATE dart_refinement_attempt"))).thenReturn(handoff);
        when(connection.prepareStatement(contains("UPDATE dart_verification_attempt"))).thenReturn(close);
        when(connection.prepareStatement(contains("INSERT INTO dart_recovery_event"))).thenReturn(history);
        when(handoff.executeUpdate()).thenReturn(1);
        when(close.executeUpdate()).thenReturn(1);
        when(history.executeUpdate()).thenReturn(1);
        var t=Instant.parse("2026-12-22T10:15:30.123456Z");
        var a=new Attempt(7,5,8,2,"EXECUTING",t,t.plusSeconds(2),t,t.plusSeconds(3),
                1,"PARSE",t,t.plusSeconds(3),t.plusSeconds(4));
        var grant=new Checkpoints.Ticket(4,11,5,7,1,"m",t.plusSeconds(5),"VERIFYING");
        var mark=new CheckpointStore.Mark(11,5,7,2,9,"CP3","a".repeat(64),
                new Checkpoints.Artifact("ref","b".repeat(64),"primary-v1"),"PENDING",0,2,null);
        store.atomic(() -> {
            store.saveAttempt(a,a.stop("VERIFYING"),t,"CP3");
            store.close(grant,"PASSED","CP4",t,"e".repeat(64));
            store.history(mark,grant,12L,t,"CP4","PENDING","ACCEPTED");
            return 1;
        });
        verify(handoff).setNull(eq(10),anyInt());
        verify(close).setObject(9,1L);
        verify(close).setString(10,"m");
        verify(close).setString(11,"PASSED");
        verify(history).setObject(5,4L);
        verify(history).setObject(6,12L);
        verify(history).setString(12,"CP4");
        verify(history).setObject(13,LocalDateTime.ofInstant(grant.until(),ZoneOffset.UTC));
        verify(connection).commit();
    }

    @Test
    void limitsOnlyLockErrorsAndStopsAfterRollback() throws Exception {
        when(db.getConnection()).thenReturn(connection);
        for (int code : List.of(1205, 1213, 1062)) {
            clearInvocations(connection);
            assertThatThrownBy(() -> store.atomic(() -> {
                throw new UncategorizedSQLException("test","test",new SQLException("test","HY000",code));
            })).isInstanceOf(UncategorizedSQLException.class);
            verify(connection,times(code == 1062 ? 1 : 3)).rollback();
            verify(connection,never()).commit();
        }
    }

    @Test
    void failedConditionalWriteAbortsTransaction() throws Exception {
        when(db.getConnection()).thenReturn(connection);
        var statement = prepared();
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        var task = new Task(5,null,null,true,"READY",4,1,1,null);
        assertThatThrownBy(() -> store.atomic(() -> {
            store.saveTask(task,task.transition("RUNNING",2,1,null),Instant.EPOCH,"CP1");
            return 1;
        })).hasMessage("STATE_CONFLICT");
        verify(statement).setObject(8,5L);
        verify(statement).setString(9,"READY");
        verify(statement).setObject(10,4L);
        verify(statement).setObject(11,1L);
        verify(connection).rollback();
        verify(connection,never()).commit();
    }

    @Test
    void mapsInputReferenceInOneLockedTaskRead() throws Exception {
        when(db.getConnection()).thenReturn(connection);
        var statement = prepared();
        var rows = mock(ResultSet.class);
        when(connection.prepareStatement(contains("FOR UPDATE"))).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true,false);
        var input = new Input("12345678",2,"0".repeat(64),3,4,"a".repeat(64),"p1",
                UUID.randomUUID(),"b".repeat(64),3);
        when(rows.getLong("id")).thenReturn(13L);
        when(rows.getLong("version_id")).thenReturn(2L);
        when(rows.getLong("release_id")).thenReturn(4L);
        when(rows.getString("corp_code")).thenReturn(input.corp());
        when(rows.getString("policy_version")).thenReturn(input.policy());
        when(rows.getString("input_manifest_ref")).thenReturn(input.reference());
        when(rows.getLong("failure_limit")).thenReturn(input.limit());
        when(rows.getBytes("input_hash")).thenReturn(HexFormat.of().parseHex(input.fingerprint()));
        var result = store.atomic(() -> store.lockTask(13));
        assertThat(result.input()).isEqualTo(input);
        assertThat(result.hash()).isEqualTo(input.fingerprint());
        verify(statement).setObject(1,13L);
        verify(connection).commit();
    }

    @Test
    void executeAndAuditUseBoundPlaceholdersAndUtcTime() throws Exception {
        when(db.getConnection()).thenReturn(connection);
        var statement = prepared();
        var audit = prepared();
        when(connection.prepareStatement(contains("UPDATE dart_refinement_attempt"))).thenReturn(statement);
        when(connection.prepareStatement(contains("INSERT INTO dart_recovery_event"))).thenReturn(audit);
        when(statement.executeUpdate()).thenReturn(1);
        when(audit.executeUpdate()).thenReturn(1);
        var now = Instant.parse("2026-12-22T03:02:01.123456Z");
        var a = new Attempt(7,5,8,2,"ASSIGNED",now,now.plusSeconds(2),null,now.plusSeconds(3),
                0,null,null,null,null);
        var task = new Task(5,null,null,true,"FAILED",3,2,1,now.plusSeconds(12));
        store.atomic(() -> {
            var failed = a.stop("REPORTED_ERROR");
            store.saveAttempt(a,failed,now,"INTERNAL");
            store.audit(task,failed,9L,now,"INTERNAL","RUNNING","FAILED",true);
            return 1;
        });
        verify(statement).setObject(17,0L);
        verify(audit).setObject(2,3L);
        verify(audit).setObject(5,9L);
        verify(audit).setObject(7,LocalDateTime.ofInstant(now,ZoneOffset.UTC));
        verify(audit).setObject(14,0L);
        verify(connection).commit();
    }
}
