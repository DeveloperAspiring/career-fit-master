package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.DispatchStore.*;

final class DispatchWire {
    private static long micros(Instant time) {
        return Math.addExact(Math.multiplyExact(time.getEpochSecond(), 1_000_000L), time.getNano() / 1000);
    }

    static long id(PrimaryMessage msg, String key) { return (Long) msg.fields().get(key); }

    static PrimaryMessage assignment(Task task, Attempt a, long resume) {
        var fields = new HashMap<String, Object>();
        fields.put("version", 1);
        fields.put("stage", task.input().stage().name());
        fields.put("type", "ASSIGN");
        // Unique pair of database keys. This identifier is not an authentication credential.
        fields.put("messageId", new UUID(task.id(), a.id()).toString());
        fields.put("workerId", a.worker());
        fields.put("taskId", task.id());
        fields.put("attemptId", a.id());
        fields.put("leaseEpoch", a.epoch());
        fields.put("inputHash", task.hash());
        fields.put("manifestId", task.input().manifest().toString());
        fields.put("acceptByUs", micros(a.acceptBy()));
        fields.put("leaseUntilUs", micros(a.lease()));
        if (resume != 0) fields.put("resumeId", resume);
        return PrimaryMessage.create(fields,task.input().stage());
    }

    static PrimaryMessage response(PrimaryMessage report, String decision) {
        var fields = new HashMap<>(report.fields());
        fields.keySet().retainAll(Set.of("version","stage","messageId","workerId","taskId",
                "attemptId","leaseEpoch","inputHash"));
        fields.put("type", "RECEIPT");
        fields.put("decision", decision);
        fields.put("reportHash", report.payloadHash());
        return PrimaryMessage.create(fields,PrimaryMessage.Stage.valueOf((String)fields.get("stage")));
    }
}
