package kr.dartbatch.common;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** Immutable wire value. Lease validity and authorization require a separate master decision. */
public final class PrimaryMessage {
    /** Default create/decode entry points remain strictly PRIMARY (004). */
    public enum Stage { PRIMARY, SECONDARY }
    public enum Kind { ASSIGN, ACCEPT, PROGRESS, CHECKPOINT, SUBMIT, ERROR, RECEIPT }
    public enum Code { INVALID_MESSAGE, PAYLOAD_MISMATCH, CONTEXT_MISMATCH, MESSAGE_CONFLICT }

    public static final class Invalid extends IllegalArgumentException {
        private final Code code;

        private Invalid(Code code) {
            super(code.name());
            this.code = code;
        }

        public Code code() { return code; }
    }

    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    private static final Map<String,Set<String>> ERRORS = Map.of(
            "MODEL_UNAVAILABLE", Set.of("TIMEOUT", "EMPTY_RESPONSE", "TRUNCATED", "BAD_VECTOR", "BAD_MASK", "BAD_MEMORY", "PROFILE_MISMATCH", "BAD_TERM", "CONTEXT_LIMIT", "BAD_CITATION", "AMBIGUOUS_SOURCE", "TOO_MANY_CLAIMS", "INVALID_USAGE"),
            "ARTIFACT_UNAVAILABLE", Set.of("ARTIFACT_IO", "ARTIFACT_CONFLICT", "CORRUPT_CHECKPOINT", "BAD_PATH"),
            "INPUT_INVALID", Set.of("DENIED", "CORRUPT_INPUT", "BAD_SCOPE", "BAD_LOCATOR", "MIXED_SCOPE", "TEXT_CHANGED", "INPUT_CHANGED", "WRONG_INPUT", "BAD_CHECKPOINT", "INCOMPATIBLE_CHECKPOINT", "UNSAFE_RESUME", "BAD_BLOCK_ID", "BAD_ALIASES", "BAD_CANDIDATE", "INVALID_CONTRACT"),
            "INTERNAL", Set.of("PROCESSING_FAILED"));
    private static final Set<String> ERROR_STEPS = Set.of("UNKNOWN", "READ_INPUT", "INPUT_READY", "RESTORE", "RESTORED", "EMBED", "EMBEDDED", "KEYWORDS", "TERMS_READY", "RETRIEVE", "GROUPS_READY", "EXTRACT", "CHECKPOINT", "SYNTHESIZE", "CITATION");
    private static final Pattern ID = Pattern.compile("[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}");
    private static final Pattern HASH = Pattern.compile("[a-f0-9]{64}");
    private static final Set<String> BASE = Set.of("version", "stage", "type", "messageId",
            "workerId", "taskId", "attemptId", "leaseEpoch", "inputHash");
    private static final Set<String> CONTEXT = Set.of("stage", "workerId", "taskId", "attemptId", "leaseEpoch", "inputHash");

    private final Map<String, Object> fields;
    private final Kind kind;
    private final String digest;

    private PrimaryMessage(TreeMap<String, Object> values, Stage expected) {
        fields = Collections.unmodifiableMap(values);
        try {
            kind = Kind.valueOf(string("type"));
        } catch (IllegalArgumentException e) {
            throw invalid();
        }
        validate(expected);
        digest = hash(JSON.writeValueAsBytes(values));
    }

    public Kind kind() { return kind; }
    public String payloadHash() { return digest; }
    public Map<String, Object> fields() { return fields; }

    /** Caller provides the fields without payloadHash. Integers are normalized to long. */
    public static PrimaryMessage create(Map<String, ?> input) {
        return create(input, Stage.PRIMARY);
    }

    public static PrimaryMessage create(Map<String, ?> input, Stage expected) {
        var values = new TreeMap<String, Object>();
        input.forEach((key, value) -> {
            require(key != null);
            if (value instanceof Integer i) values.put(key, i.longValue());
            else if (value instanceof String || value instanceof Long) values.put(key, value);
            else throw invalid();
        });
        return new PrimaryMessage(values, expected);
    }

    public byte[] encode() {
        var result = new TreeMap<>(fields);
        result.put("payloadHash", digest);
        return JSON.writeValueAsBytes(result);
    }

    public static PrimaryMessage decode(byte[] bytes) {
        return decode(bytes, Stage.PRIMARY);
    }

    public static PrimaryMessage decode(byte[] bytes, Stage expected) {
        require(bytes != null && bytes.length > 0 && bytes.length <= 4096);
        var values = new TreeMap<String, Object>();
        try {
            String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
            require(!text.startsWith("\uFEFF"));
            var node = JSON.readTree(text);
            require(node != null && node.isObject());
            for (var entry : node.properties()) {
                var value = entry.getValue();
                if (value.isString()) values.put(entry.getKey(), value.stringValue());
                else if (value.isIntegralNumber() && value.canConvertToLong())
                    values.put(entry.getKey(), value.longValue());
                else throw invalid();
            }
        } catch (CharacterCodingException | JacksonException ex) {
            throw invalid();
        }
        var claimed = values.remove("payloadHash");
        require(claimed instanceof String s && HASH.matcher(s).matches());
        var result = new PrimaryMessage(values, expected);
        if (!result.digest.equals(claimed)) throw new Invalid(Code.PAYLOAD_MISMATCH);
        return result;
    }

    private void validate(Stage expected) {
        require(number("version") == 1 && expected.name().equals(string("stage")));
        require(ID.matcher(string("messageId")).matches() && HASH.matcher(string("inputHash")).matches());
        for (var id : Set.of("workerId", "taskId", "attemptId", "leaseEpoch")) number(id);
        switch (kind) {
            case ASSIGN -> {
                require(ID.matcher(string("manifestId")).matches());
                require(number("acceptByUs") <= number("leaseUntilUs"));
                if (fields.containsKey("resumeId")) number("resumeId");
                exact(fields.containsKey("resumeId") ? 4 : 3);
            }
            case ACCEPT -> exact(0);
            case PROGRESS -> {
                number("progressSeq");
                var steps = expected == Stage.PRIMARY ? Set.of("PARSE","STRUCTURE","REVIEW","EXPORT")
                        : Set.of("INPUT_READY","EMBEDDED","TERMS_READY","GROUPS_READY","EXTRACT","RESTORED");
                require(steps.contains(string("substep")));
                exact(2);
            }
            case CHECKPOINT, SUBMIT -> {
                require(ID.matcher(string("artifactId")).matches() && HASH.matcher(string("artifactHash")).matches());
                if (kind == Kind.CHECKPOINT) require(number("ordinal") <= 4294967295L);
                exact(kind == Kind.CHECKPOINT ? 3 : 2);
            }
            case ERROR -> {
                String category = string("errorCode");
                require(ERRORS.containsKey(category));
                if (fields.containsKey("errorDetail")) {
                    require(expected == Stage.SECONDARY);
                    require(ERRORS.get(category).contains(string("errorDetail")));
                    String step = string("errorStep");
                    require(ERROR_STEPS.contains(step) || step.matches("EXTRACT_[1-9][0-9]{0,5}"));
                    exact(3);
                } else exact(1);
            }
            case RECEIPT -> {
                require(Set.of("ACCEPTED", "REJECTED", "STALE").contains(string("decision")));
                require(HASH.matcher(string("reportHash")).matches());
                exact(2);
            }
        }
    }

    public void requireReportFor(PrimaryMessage assignment) {
        if (!isReport() || assignment.kind != Kind.ASSIGN || !sameContext(assignment))
            throw new Invalid(Code.CONTEXT_MISMATCH);
    }

    public void requireReceiptFor(PrimaryMessage report) {
        if (kind != Kind.RECEIPT || !report.isReport() || !sameContext(report)
                || !string("messageId").equals(report.string("messageId"))
                || !string("reportHash").equals(report.digest)) throw new Invalid(Code.CONTEXT_MISMATCH);
    }

    public boolean isReplayOf(PrimaryMessage previous) {
        if (!isReport() || !previous.isReport()) throw new Invalid(Code.CONTEXT_MISMATCH);
        if (number("workerId") != previous.number("workerId")
                || !string("messageId").equals(previous.string("messageId"))) return false;
        if (!digest.equals(previous.digest)) throw new Invalid(Code.MESSAGE_CONFLICT);
        return true;
    }

    private boolean sameContext(PrimaryMessage other) {
        return CONTEXT.stream().allMatch(key -> fields.get(key).equals(other.fields.get(key)));
    }

    private boolean isReport() { return kind != Kind.ASSIGN && kind != Kind.RECEIPT; }

    private void exact(int extras) {
        require(fields.keySet().containsAll(BASE) && fields.size() == BASE.size() + extras);
    }

    private String string(String key) {
        if (fields.get(key) instanceof String s) return s;
        throw invalid();
    }

    private long number(String key) {
        if (fields.get(key) instanceof Long n && n > 0) return n;
        throw invalid();
    }

    private static String hash(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable");
        }
    }

    private static void require(boolean valid) {
        if (!valid) throw invalid();
    }

    private static Invalid invalid() { return new Invalid(Code.INVALID_MESSAGE); }
}
