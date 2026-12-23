package kr.dartbatch.master;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;

/** Only digests of independently provisioned random 32-byte credentials are configured. */
public final class WorkerAuth {
    private final Map<UUID, byte[]> allowed = new HashMap<>();

    public WorkerAuth(Map<UUID, String> fingerprints) {
        if (fingerprints.values().stream().distinct().count() != fingerprints.size())
            throw new IllegalArgumentException("REUSED_CREDENTIAL");
        fingerprints.forEach((id, digest) -> {
            if (id == null || digest == null || !digest.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("INVALID_FINGERPRINT");
            allowed.put(id, HexFormat.of().parseHex(digest));
        });
    }

    void check(UUID node, byte[] token) {
        byte[] expected = allowed.get(node);
        if (token == null || token.length != 32 || expected == null
                || !MessageDigest.isEqual(expected, digest(token))) throw denied();
    }

    static SecurityException denied() { return new SecurityException("WORKER_DENIED"); }

    static byte[] digest(byte[] token) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(token);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("DIGEST_UNAVAILABLE");
        }
    }
}
