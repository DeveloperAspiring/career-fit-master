package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import kr.dartbatch.common.PrimaryMessage;

/** The master owns this boundary. A worker can never supply a verification decision. */
public final class Checkpoints {
    private Checkpoints() {}

    public record Policy(String verifier, Duration window, Duration retryDelay, int failureLimit) {
        public Policy {
            if (!verifier.matches("[A-Za-z0-9_.-]{1,64}") || failureLimit < 1) throw new IllegalArgumentException();
            for (var duration : List.of(window,retryDelay))
                if (duration.toNanos() < 1000 || duration.getNano()%1000 != 0) throw new IllegalArgumentException();
        }
    }
    public record Artifact(String ref, String hash, String format) {}
    public record Ticket(long id, long checkpoint, long task, long attempt, long epoch, String owner,
                         Instant until, String state) {}
    public enum Verdict { PASSED, TEMPORARY, DAMAGED, QUARANTINE }
    public record Review(Verdict verdict, String evidence) {
        public Review {
            Objects.requireNonNull(verdict);
            if (evidence == null || !evidence.matches("[a-f0-9]{64}")) throw new IllegalArgumentException();
        }
    }
    public enum Outcome { ADOPTED, RETRY_CHECK, RETRY_TASK, HELD, STALE, BLOCKED }
    public record Decision(Outcome outcome, Long resultId) {}
    public record Target(Ticket ticket, PrimaryDispatcher.Input input, Artifact file) {}

    public interface Storage {
        // Durable master-owned copies only. On transient I/O, throw instead of asserting corruption.
        Artifact capture(PrimaryMessage msg, PrimaryDispatcher.Input input);
        boolean intact(Artifact artifact);
        void provision(PrimaryMessage assignment, Artifact artifact);
    }
    public record Config(Policy policy, Storage storage) {
        public Config {
            Objects.requireNonNull(policy);
            Objects.requireNonNull(storage);
        }
    }
}
