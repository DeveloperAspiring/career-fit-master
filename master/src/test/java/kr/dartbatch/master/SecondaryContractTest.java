package kr.dartbatch.master;

import java.time.Instant;
import java.util.*;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.common.PrimaryMessage.Stage;
import static org.assertj.core.api.Assertions.*;
import org.junit.jupiter.api.Test;

class SecondaryContractTest {
    private static final String HASH="f".repeat(64);
    private static final PrimaryDispatcher.Parent PARENT=new PrimaryDispatcher.Parent(17,3,HASH);
    private static final PrimaryDispatcher.Input INPUT=new PrimaryDispatcher.Input("00000001",2,HASH,3,
            7,HASH,"v1",UUID.randomUUID(),HASH,3,PARENT);

    @Test void explicitStageAndProgressVocabulary() {
        var fields=new HashMap<String,Object>();
        fields.put("type","PROGRESS");
        fields.put("stage","SECONDARY");
        fields.put("version",1L);
        fields.put("workerId",3L);
        fields.put("taskId",2L);
        fields.put("attemptId",1L);
        fields.put("leaseEpoch",1L);
        fields.put("inputHash",HASH);
        fields.put("messageId",UUID.randomUUID().toString());
        fields.put("progressSeq",2L);
        fields.put("substep","RESTORED");
        var report=PrimaryMessage.create(fields,Stage.SECONDARY);
        assertThat(PrimaryMessage.decode(report.encode(),Stage.SECONDARY).fields()).isEqualTo(report.fields());
        assertThatThrownBy(()->PrimaryMessage.decode(report.encode())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(()->PrimaryMessage.create(fields)).isInstanceOf(IllegalArgumentException.class);
        var other=new HashMap<>(fields);
        other.keySet().removeAll(Set.of("substep","progressSeq"));
        other.put("type","ASSIGN");
        other.put("stage","PRIMARY");
        other.put("manifestId",UUID.randomUUID().toString());
        other.put("acceptByUs",1L);
        other.put("leaseUntilUs",2L);
        var primary=PrimaryMessage.create(other);
        assertThatThrownBy(()->report.requireReportFor(primary)).isInstanceOf(IllegalArgumentException.class);
        fields.put("substep","PARSE");
        assertThatThrownBy(()->PrimaryMessage.create(fields,Stage.SECONDARY)).isInstanceOf(IllegalArgumentException.class);
        fields.put("stage","PRIMARY");
        assertThatThrownBy(()->PrimaryMessage.decode(PrimaryMessage.create(fields).encode(),Stage.SECONDARY))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private DispatchStore.Source source(PrimaryDispatcher.Parent parent) {
        return new DispatchStore.Source(INPUT.corp(),3,HASH,HASH,true,Instant.EPOCH,
                Instant.EPOCH.plusSeconds(99),false,parent);
    }

    @Test void parentAndValidityAreNotInterchangeable() {
        assertThat(INPUT.stage()).isEqualTo(Stage.SECONDARY);
        assertThat(INPUT.fingerprint()).isEqualTo(INPUT.manifestHash());
        assertThat(source(PARENT).valid(INPUT,Instant.EPOCH)).isTrue();
        assertThat(source(PARENT).valid(INPUT,Instant.EPOCH.plusSeconds(99))).isFalse();
        for(var parent:Arrays.asList(null,new PrimaryDispatcher.Parent(17,4,HASH),
                new PrimaryDispatcher.Parent(18,3,HASH),new PrimaryDispatcher.Parent(17,3,"0".repeat(64))))
            assertThat(source(parent).valid(INPUT,Instant.EPOCH)).isFalse();
    }

    @Test void profileIsCanonicalAndBoundToRules() {
        var a=new LinkedHashMap<String,String>();
        a.put("rules",HASH);
        a.put("encoder","0".repeat(64));
        assertThat(SecondaryMaster.profileHash(a)).isEqualTo(SecondaryMaster.profileHash(a.reversed()));
        assertThat(SecondaryMaster.profileHash(a)).isNotEqualTo(SecondaryMaster.profileHash(Map.of("rules",HASH)));
    }
}
