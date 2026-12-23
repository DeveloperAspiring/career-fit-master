package kr.dartbatch.common;

import java.io.BufferedReader;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;

class PrimaryMessageTest {
    private static final String ID = "11223344-5566-4788-9090-112233445566";
    private static final String ARTIFACT = "12345678-1234-4123-8123-000000000000";
    private static final String HASH = "a".repeat(64);
    private static final Map<String, Object> BASE = Map.of(
            "version", 1, "stage", "PRIMARY", "messageId", ID, "workerId", 2, "taskId", 3,
            "attemptId", 4, "leaseEpoch", 5, "inputHash", HASH);
    private static final String GOLDEN = "b368a9365841c59f7cd3df0cf13607f2a59561b6074f8924689537499eb99f80";

    private static PrimaryMessage frame(String kind, Map<String, ?> extra) {
        var fields = new HashMap<>(BASE);
        fields.put("type", kind);
        fields.putAll(extra);
        return PrimaryMessage.create(fields);
    }

    private static List<PrimaryMessage> examples() {
        return List.of(
                frame("ASSIGN", Map.of("acceptByUs", 10, "leaseUntilUs", 20, "manifestId", ARTIFACT)),
                frame("ACCEPT", Map.of()),
                frame("PROGRESS", Map.of("progressSeq", 9, "substep", "STRUCTURE")),
                frame("CHECKPOINT", Map.of("artifactId", ARTIFACT, "artifactHash", HASH, "ordinal", 4294967295L)),
                frame("SUBMIT", Map.of("artifactId", ARTIFACT, "artifactHash", HASH)),
                frame("ERROR", Map.of("errorCode", "INPUT_INVALID")),
                frame("RECEIPT", Map.of("decision", "ACCEPTED", "reportHash", GOLDEN)),
                frame("ASSIGN", Map.of("acceptByUs", 10, "leaseUntilUs", 10, "manifestId", ARTIFACT,
                        "resumeId", Long.MAX_VALUE)));
    }

    @Test
    void identityAndReplayRequireMatchingWorkerAndContent() {
        var cases = examples();
        var accept = cases.get(1);
        assertThat(accept.payloadHash()).isEqualTo(GOLDEN);
        assertThatThrownBy(() -> accept.fields().clear()).isInstanceOf(UnsupportedOperationException.class);
        for (var report : cases.subList(1, 6)) report.requireReportFor(cases.getFirst());
        cases.get(6).requireReceiptFor(accept);
        assertThatThrownBy(() -> cases.get(6).requireReceiptFor(cases.get(2))).hasMessage("CONTEXT_MISMATCH");
        assertThatThrownBy(() -> frame("ACCEPT", Map.of("leaseEpoch", 6)).requireReportFor(cases.getFirst()))
                .hasMessage("CONTEXT_MISMATCH");
        assertThatThrownBy(() -> cases.get(3).isReplayOf(accept)).hasMessage("MESSAGE_CONFLICT");
        assertThat(frame("ACCEPT", Map.of("workerId", 9)).isReplayOf(accept)).isFalse();
        String padded = "  " + new String(accept.encode(), UTF_8) + "\n";
        assertThat(PrimaryMessage.decode(padded.getBytes(UTF_8)).isReplayOf(accept)).isTrue();
    }

    @Test
    void creationEnforcesPositiveIdsAndKindSpecificFields() {
        for (var bad : List.of(Map.of("stage", "OTHER"), Map.of("taskId", 0),
                Map.of("raw", "sensitive-marker"), Map.of("attemptId", true), Map.of("leaseEpoch", 1.0),
                Map.of("messageId", "BAD"), Map.of("inputHash", HASH.toUpperCase()))) {
            assertThatThrownBy(() -> frame("ACCEPT", bad)).hasMessage("INVALID_MESSAGE");
        }
        assertThatThrownBy(() -> frame("CHECKPOINT", Map.of("artifactId", ARTIFACT,
                "artifactHash", HASH, "ordinal", 4294967296L))).hasMessage("INVALID_MESSAGE");
        assertThatThrownBy(() -> frame("ASSIGN", Map.of("manifestId", ID, "acceptByUs", 31,
                "leaseUntilUs", 30))).hasMessage("INVALID_MESSAGE");
    }

    private static String exchange(byte[] bytes, BufferedReader in, PrintWriter out) throws Exception {
        out.println(Base64.getEncoder().encodeToString(bytes));
        return in.readLine();
    }

    @Test
    @Timeout(35)
    void javaPythonRoundTripAndFailureParity() throws Exception {
        var python = new ProcessBuilder("python", "-B", "src/test/python/interop.py")
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try (var input = python.inputReader(StandardCharsets.US_ASCII);
             var output = new PrintWriter(python.getOutputStream(), true, StandardCharsets.US_ASCII)) {
            for (var frame : examples()) {
                byte[] original = frame.encode();
                var returned = Base64.getDecoder().decode(exchange(original, input, output));
                assertThat(returned).isEqualTo(original);
                assertThat(PrimaryMessage.decode(returned).fields()).isEqualTo(frame.fields());
            }
            String wire = new String(examples().get(1).encode(), UTF_8);
            String padded = wire + " ".repeat(4096 - wire.length());
            String otherOrder = "{\"workerId\":2," + wire.substring(1).replace(",\"workerId\":2", "");
            for (String same : List.of(padded, otherOrder, wire.replace("PRIMARY", "PRIM\\u0041RY"))) {
                byte[] raw = same.getBytes(UTF_8);
                assertThat(PrimaryMessage.decode(raw).payloadHash()).isEqualTo(GOLDEN);
                assertThat(Base64.getDecoder().decode(exchange(raw, input, output))).isEqualTo(wire.getBytes(UTF_8));
            }
            for (var bad : List.of("", " ", "[]", padded + " ", wire + "{}", "\uFEFF" + wire,
                    wire.replace("PRIMARY", "PRIM\\u00e9RY"), wire.replace("PRIMARY", "PRIM\\u0000RY"),
                    wire.replace("PRIMARY", "SECONDARY"), wire.replace(ID, ID.replace("44", "AF")),
                    "{\"ta\\u0073kId\":3," + wire.substring(1), "{\"taskId\":3," + wire.substring(1),
                    "{\"extra\":\"private-marker\"," + wire.substring(1))) {
                rejectInBoth(bad.getBytes(UTF_8), "INVALID_MESSAGE", input, output);
            }
            for (String number : List.of("2e0", "1e400", "NaN", "2.0", "-0", "-1", "null",
                    "true", "\"2\"", "9223372036854775808", "[]", "{}")) {
                rejectInBoth(wire.replace("\"workerId\":2", "\"workerId\":" + number).getBytes(UTF_8),
                        "INVALID_MESSAGE", input, output);
            }
            rejectInBoth(new byte[]{(byte) 0xff}, "INVALID_MESSAGE", input, output);
            rejectInBoth(wire.replace("\"taskId\":3", "\"taskId\":4").getBytes(UTF_8),
                    "PAYLOAD_MISMATCH", input, output);
        } finally {
            if (!python.waitFor(3, TimeUnit.SECONDS)) python.destroyForcibly();
        }
        assertThat(python.exitValue()).isZero();
    }

    private static void rejectInBoth(byte[] raw, String reason, BufferedReader input, PrintWriter output)
            throws Exception {
        assertThatThrownBy(() -> PrimaryMessage.decode(raw)).isInstanceOf(PrimaryMessage.Invalid.class)
                .hasMessage(reason).hasNoCause();
        assertThat(exchange(raw, input, output)).isEqualTo(reason);
    }
}
