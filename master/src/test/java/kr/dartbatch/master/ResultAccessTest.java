package kr.dartbatch.master;

import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class ResultAccessTest {
    @Test void outOfOrderAndRepeatedRequestsCannotLowerReceiverVersion() {
        var old = new ResultAccess.Notice(5,1,6,"internal");
        var latest = new ResultAccess.Notice(6,1,7,"internal");
        assertThat(latest.newerThan(6)).isTrue();
        assertThat(old.newerThan(7)).isFalse();
        assertThat(latest.newerThan(7)).isFalse();
    }

    @Test void invalidCommandsDoNotConnect() {
        var db=mock(DataSource.class);
        var access=new ResultAccess(db);
        assertThatIllegalArgumentException().isThrownBy(()->access.block(1,0,"INVALID","local"));
        assertThatIllegalArgumentException().isThrownBy(()->access.block(1,1,"INVALID","http://external"));
        assertThatIllegalArgumentException().isThrownBy(()->access.deliver(0,n->true));
        verifyNoInteractions(db);
    }
}
