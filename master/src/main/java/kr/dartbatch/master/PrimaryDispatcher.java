package kr.dartbatch.master;

import java.time.*;
import java.util.*;

import java.nio.charset.StandardCharsets;
import javax.sql.DataSource;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.DispatchStore.*;
import kr.dartbatch.master.WorkerRegistry.*;
import kr.dartbatch.master.Checkpoints.*;
import static kr.dartbatch.master.DispatchWire.*;
import static kr.dartbatch.master.DispatchStore.min;

/** Authenticated commands. Each result is visible to its caller only after commit. */
public final class PrimaryDispatcher {
    public record Parent(long result, long validity, String artifact) {
        public Parent {
            if (result<=0 || validity<=0 || !artifact.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("INVALID_PARENT");
        }
    }
    public record Input(String corp, long version, String content, long rights, long release,
                        String bundle, String policy, UUID manifest, String manifestHash, long limit, Parent parent) {
        public Input(String corp,long version,String content,long rights,long release,String bundle,
                     String policy,UUID manifest,String manifestHash,long limit) {
            this(corp,version,content,rights,release,bundle,policy,manifest,manifestHash,limit,null);
        }
        public PrimaryMessage.Stage stage() {
            return parent==null ? PrimaryMessage.Stage.PRIMARY : PrimaryMessage.Stage.SECONDARY;
        }
        String format(boolean checkpoint) {
            return parent==null ? (checkpoint?"structure-v1":"primary-v1")
                    : (checkpoint?"secondary-candidates-v1":"secondary-result-v1");
        }
        public Input {
            if (!corp.matches("[0-9]{8}") || version <= 0 || rights <= 0 || release <= 0
                    || limit < 1 || limit > 4294967295L || !policy.matches("[a-zA-Z0-9._-]{1,64}")
                    || manifest == null || !content.matches("[a-f0-9]{64}")
                    || !bundle.matches("[a-f0-9]{64}") || !manifestHash.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("INVALID_INPUT");
        }
        String reference() {
            return manifest + ":" + manifestHash + ":" + rights + ":" + content + ":" + bundle
                    + (parent==null ? "" : ":"+parent.artifact());
        }
        public String fingerprint() {
            // 019 hashes the canonical input manifest itself, including lineage and profile.
            if (parent!=null) return manifestHash;
            String value = "PRIMARY:1:" + corp + ":" + version + ":" + release + ":" + policy + ":" + reference();
            return HexFormat.of().formatHex(WorkerAuth.digest(value.getBytes(StandardCharsets.UTF_8)));
        }
    }

    public record Timing(Duration accept, Duration lease, Duration progress, Duration total,
                         Duration backoff, Duration maxBackoff) {
        public Timing {
            for (var d : List.of(accept, lease, progress, total, backoff, maxBackoff))
                if (d.toNanos() < 1000 || d.getNano() % 1000 != 0)
                    throw new IllegalArgumentException("INVALID_DURATION");
            if (accept.compareTo(lease) > 0 || backoff.compareTo(maxBackoff) > 0) throw new IllegalArgumentException("INVALID_DEADLINE");
        }

        Duration retryDelay(long count) {
            long cap = maxBackoff.toNanos() / 1000;
            long bound = backoff.toNanos() / 1000;
            for (long i = 1; i < count && bound < cap; i++) bound = Math.min(cap, bound * 2);
            long micros = java.util.concurrent.ThreadLocalRandom.current().nextLong((bound + 1) / 2, bound + 1);
            return Duration.ofNanos(micros * 1000);
        }
    }

    final DispatchStore store;
    private final CheckpointCoordinator checkpoints;
    private final WorkerAuth auth;
    private final Timing timing;

    public PrimaryDispatcher(DataSource database, WorkerAuth auth, Timing timing) {
        this(new JdbcDispatchStore(database), auth, timing);
    }

    PrimaryDispatcher(DispatchStore store, WorkerAuth auth, Timing timing) {
        this(store,auth,timing,null);
    }

    public PrimaryDispatcher(DataSource source, WorkerAuth auth, Timing timing, Config config) {
        this(new JdbcDispatchStore(source),auth,timing,config);
    }

    PrimaryDispatcher(DispatchStore store, WorkerAuth auth, Timing timing, Config config) {
        this.checkpoints = config == null ? null : new CheckpointCoordinator(this,config,store);
        this.store = store;
        this.auth = auth;
        this.timing = timing;
    }

    public long prepare(Input input) {
        if (store.stage()!=input.stage()) throw new IllegalArgumentException("STAGE_MISMATCH");
        return store.atomic(() -> {
            var source = store.lockSource(input.version(), input.release());
            String hash = input.fingerprint();
            var previous = store.findInput(input.version(), hash);
            Instant now = store.now();
            if (source == null || !source.valid(input, now) || (previous == null && source.retired())) throw new IllegalStateException("INPUT_BLOCKED");
            if (previous != null) {
                // Operator-approved retry budget changes must not break a replay of the original CP0.
                if (!previous.input().reference().equals(input.reference()) || !Objects.equals(previous.input().parent(),input.parent())
                        || previous.input().release()!=input.release() || !previous.input().policy().equals(input.policy())
                        || !previous.current() || !previous.hash().equals(hash)
                        || !previous.input().fingerprint().equals(hash)
                        || (previous.input().limit()!=input.limit() && !store.adjusted(previous.id())))
                    throw new IllegalStateException("INPUT_CONFLICT");
                return previous.id();
            }
            long id = store.insertTask(input, hash, now);
            var task = new Task(id, input, hash, true, "READY", 1, 0, 0, null);
            store.audit(task, null, null, now, "CP0", null, "READY", true);
            return id;
        });
    }

    boolean recoverable() { return checkpoints != null; }

    public CheckpointCoordinator checkpoints() { return Objects.requireNonNull(checkpoints,"CHECKPOINTS_DISABLED"); }

    record Locked(Source source, Task task, Attempt attempt) {
        boolean valid(Instant now) {
            return source != null && source.valid(task.input(), now) && task.input().fingerprint().equals(task.hash());
        }
        boolean live() {
            return task.current() && task.status().equals("RUNNING") && attempt != null
                    && attempt.owned() && task.epoch() == attempt.epoch();
        }
    }

    Locked lock(Candidate target) {
        var route = store.route(target.task());
        if (route == null) throw WorkerAuth.denied();
        var source = store.lockSource(route.version(), route.release());
        var task = store.lockTask(target.task());
        if (task == null || task.input().version() != route.version() || task.input().release() != route.release())
            throw new IllegalStateException("ROUTE_CHANGED");
        var attempt = target.attempt() == 0 ? null : store.lockAttempt(target.attempt());
        if (target.attempt() != 0 && (attempt == null || attempt.task() != task.id())) throw WorkerAuth.denied();
        return new Locked(source, task, attempt);
    }

    private Node worker(UUID key, long id) {
        var node = store.lockNode(key);
        if (node == null || node.id() != id || node.availability() == Availability.ISOLATED)
            throw WorkerAuth.denied();
        return node;
    }

    public Optional<PrimaryMessage> pull(UUID key, byte[] token, long workerId) {
        auth.check(key, token);
        if (!store.atomic(() -> worker(key, workerId).available(store.now()))) return Optional.empty();
        Candidate owned = store.active(workerId);
        var candidates = owned == null ? store.pending(32) : List.of(owned);
        for (var candidate : candidates) {
            var resume = checkpoints == null ? null : checkpoints.inspectResume(candidate);
            var result = store.atomic(() -> assign(key, workerId, candidate, resume));
            if (result != null) {
                if (result.fields().containsKey("resumeId"))
                    checkpoints().deliver(result);
                return Optional.of(result);
            }
        }
        return Optional.empty();
    }

    private PrimaryMessage assign(UUID key, long workerId, Candidate candidate, CheckpointCoordinator.Resume resume) {
        var ctx = lock(candidate);
        var task = ctx.task();
        long resumeId = checkpoints == null ? 0 : checkpoints.bindable(ctx,resume);
        var node = worker(key, workerId);
        var active = store.active(workerId);
        Instant now = store.now();
        if (!node.available(now)) return null;
        if (ctx.attempt() != null) {
            if (!candidate.equals(active) || !ctx.live() || reap(ctx, now)) return null;
            return ctx.attempt().state().equals("ASSIGNED") ? assignment(task, ctx.attempt(), store.resumed(ctx.attempt().id())) : null;
        }
        if (active != null || !task.ready(now)) return null;
        if (!ctx.valid(now)) {
            transition(task, task.transition("HELD", task.epoch(), task.failures(), null),
                    null, null, now, "INPUT_BLOCKED");
            return null;
        }
        if (task.status().equals("FAILED")) {
            var ready = task.transition("READY", task.epoch(), task.failures(), null);
            transition(task, ready, null, null, now, "RETRY_READY");
            task = ready;
        }
        var next = task.transition("RUNNING", Math.incrementExact(task.epoch()), task.failures(), null);
        var accept = now.plus(timing.accept());
        var lease = now.plus(timing.lease());
        long id = store.insertAttempt(next, workerId, now, accept, lease);
        var attempt = new Attempt(id, task.id(), workerId, next.epoch(), "ASSIGNED", now,
                accept, null, lease, 0, null, null, null, null);
        if (resumeId > 0) store.bindResume(attempt,resumeId);
        transition(task, next, attempt, null, now, "CP1");
        return assignment(next, attempt, resumeId);
    }

    void transition(Task task, Task next, Attempt attempt, Long receipt, Instant now, String reason) {
        store.saveTask(task, next, now, reason);
        store.audit(next, attempt, receipt, now, reason, task.status(), next.status(), true);
    }

    /** The single active TLS session owns this stage-specific installation. Never undo CP3. */
    void disconnected(long workerId, PrimaryMessage expected) {
        var candidate=store.active(workerId);
        if(candidate==null || (expected!=null && (candidate.task()!=id(expected,"taskId")
                || candidate.attempt()!=id(expected,"attemptId")))) return;
        store.atomic(()->{
            var ctx=lock(candidate);
            var now=store.now();
            if(ctx.live() && ctx.attempt().worker()==workerId && !reap(ctx,now))
                finish(ctx,now,null,"TIMED_OUT","LINK_LOST",false);
            return null;
        });
    }

    boolean stillOwned(PrimaryMessage job) {
        return store.atomic(()->{
            var ctx=lock(new Candidate(id(job,"taskId"),id(job,"attemptId")));
            return ctx.live() && ctx.attempt().worker()==id(job,"workerId")
                    && ctx.attempt().epoch()==id(job,"leaseEpoch") && !reap(ctx,store.now());
        });
    }

    public int scan(int limit) {
        if (limit < 1 || limit > 1000) throw new IllegalArgumentException("INVALID_SCAN_LIMIT");
        int count = 0;
        for (var candidate : store.expired(limit)) {
            if (store.atomic(() -> {
                var ctx = lock(candidate);
                Instant now = store.now();
                var a = ctx.attempt();
                if (!ctx.task().current() && a.owned()) {
                    // A replacement may already be active. Never count a failure against it.
                    store.saveAttempt(a, a.stop("REVOKED"), now, "SUPERSEDED");
                    store.audit(ctx.task(), a, null, now, "SUPERSEDED", a.state(), "REVOKED", false);
                    return true;
                }
                return ctx.live() && reap(ctx, now);
            })) count++;
        }
        return count;
    }

    boolean reap(Locked ctx, Instant now) {
        var a = ctx.attempt();
        if (now.isBefore(a.assigned()) || (a.accepted() != null && now.isBefore(a.accepted()))
                || (a.progress() != null && now.isBefore(a.progress())))
            throw new IllegalStateException("CLOCK_REGRESSION");
        if (!ctx.valid(now)) {
            finish(ctx, now, null, "REVOKED", "INPUT_BLOCKED", true);
        } else if (!now.isBefore(a.deadline())) {
            String cause = a.accepted() == null ? "ACCEPT_TIMEOUT"
                    : a.deadline().equals(a.end()) ? "RUN_TIMEOUT"
                    : a.deadline().equals(a.lease()) ? "LEASE_EXPIRED" : "NO_PROGRESS";
            finish(ctx, now, null, "TIMED_OUT", cause, false);
        } else return false;
        return true;
    }

    void finish(Locked ctx, Instant now, Long receipt, String state, String reason, boolean hold) {
        finish(ctx, now, receipt, state, reason, hold, ctx.attempt().step());
    }

    private void finish(Locked ctx, Instant now, Long receipt, String state, String reason,
                        boolean hold, String finalStep) {
        var task = ctx.task();
        if (state.equals("REVOKED") && checkpoints!=null && task.input().parent()!=null)
            checkpoints.taint(ctx.attempt(),now);
        var stopped = ctx.attempt().stop(state,finalStep);
        store.saveAttempt(ctx.attempt(), stopped, now, reason);
        long count = task.failures() + (state.equals("REVOKED") ? 0 : 1);
        boolean retry = !hold && count < task.input().limit();
        var next = task.transition(retry ? "FAILED" : "HELD", task.epoch(), count,
                retry ? now.plus(timing.retryDelay(count)) : null);
        transition(task, next, stopped, receipt, now, reason);
    }

    public PrimaryMessage report(UUID key, byte[] token, PrimaryMessage msg) {
        auth.check(key, token);
        if (!store.stage().name().equals(msg.fields().get("stage"))) throw WorkerAuth.denied();
        if (msg.kind() == PrimaryMessage.Kind.ASSIGN || msg.kind() == PrimaryMessage.Kind.RECEIPT)
            throw new IllegalArgumentException("INVALID_REPORT");
        Artifact artifact = null;
        if (checkpoints != null && (msg.kind()==PrimaryMessage.Kind.CHECKPOINT || msg.kind()==PrimaryMessage.Kind.SUBMIT)) {
            // First pass handles replays without needing the worker's files again.
            var input = new java.util.concurrent.atomic.AtomicReference<Input>();
            var reply = store.atomic(() -> decide(key,msg,null,input));
            if (reply != null) return reply;
            try {
                artifact = checkpoints.capture(msg,input.get());
            } catch (IllegalArgumentException malformed) {
                // A malformed artifact receives a durable rejection. I/O errors are retryable.
            }
        }
        var file = artifact;
        return store.atomic(() -> decide(key,msg,file,null));
    }

    static boolean taintsCheckpoint(PrimaryMessage message) {
        var fields = message.fields();
        if (!fields.containsKey("errorDetail")) return "INPUT_INVALID".equals(fields.get("errorCode"));
        return switch ((String) fields.get("errorDetail")) {
            case "CORRUPT_INPUT", "TEXT_CHANGED", "INPUT_CHANGED", "WRONG_INPUT", "BAD_LOCATOR",
                    "MIXED_SCOPE", "BAD_SCOPE", "BAD_BLOCK_ID", "CORRUPT_CHECKPOINT" -> true;
            case "BAD_CHECKPOINT", "BAD_ALIASES", "BAD_CANDIDATE" -> "RESTORE".equals(fields.get("errorStep"));
            default -> false;
        };
    }

    static String errorReason(PrimaryMessage message) {
        var fields = message.fields();
        String category = (String) fields.get("errorCode");
        return fields.containsKey("errorDetail")
                ? category + ":" + fields.get("errorStep") + ":" + fields.get("errorDetail")
                : category;
    }

    private PrimaryMessage decide(UUID key, PrimaryMessage msg, Artifact file, java.util.concurrent.atomic.AtomicReference<Input> preflight) {
        var ctx = lock(new Candidate(id(msg, "taskId"), id(msg, "attemptId")));
        var a = ctx.attempt();
        var node = worker(key, id(msg, "workerId"));
        if (a.worker() != node.id()) throw WorkerAuth.denied();
        var message = (String) msg.fields().get("messageId");
        var old = store.receipt(node.id(), message);
        Instant now = store.now();
        if (old != null) {
            if (old.hash().equals(msg.payloadHash())) return response(msg, old.decision());
            store.changeNode(node, new Node(node.id(), key, Availability.ISOLATED, node.heartbeat(), node.due()),
                    now, "MESSAGE_CONFLICT");
            return response(msg, "REJECTED");
        }
        boolean matches = a.epoch() == id(msg, "leaseEpoch") && ctx.task().hash().equals(msg.fields().get("inputHash"));
        if (!matches) throw WorkerAuth.denied();
        boolean stale = !ctx.live() || reap(ctx, now);
        // Heartbeat loss blocks new work, but an authenticated owner can still surrender a live lease.
        boolean accept = !stale && (node.available(now) || msg.kind()==PrimaryMessage.Kind.ERROR) && switch (msg.kind()) {
            case ACCEPT -> a.state().equals("ASSIGNED");
            case PROGRESS -> a.state().equals("EXECUTING") && id(msg, "progressSeq") > a.seq();
            case ERROR -> true;
            case CHECKPOINT, SUBMIT -> checkpoints != null && a.state().equals("EXECUTING")
                    && checkpoints.allowed(ctx,msg) && (preflight != null || file != null);
            default -> false;
        };
        if (accept && preflight != null) {
            preflight.set(ctx.task().input());
            return null;
        }
        String decision = stale ? "STALE" : accept ? "ACCEPTED" : "REJECTED";
        String reason = !accept ? decision : msg.kind() == PrimaryMessage.Kind.ERROR
                ? errorReason(msg) : msg.kind().name();
        long receipt = store.receive(a, message, msg.kind().name(),
                new Receipt(msg.payloadHash(), decision), now, reason);
        if (accept && file != null) {
            checkpoints.receive(ctx,msg,receipt,file,now);
        } else if (accept && msg.kind() == PrimaryMessage.Kind.ERROR) {
            boolean invalid = "INPUT_INVALID".equals(msg.fields().get("errorCode"));
            if (checkpoints != null && taintsCheckpoint(msg)) checkpoints.taint(a,now);
            finish(ctx, now, receipt, "REPORTED_ERROR", reason, invalid,
                    (String) msg.fields().getOrDefault("errorStep", a.step()));
        } else if (accept) {
            boolean first = msg.kind() == PrimaryMessage.Kind.ACCEPT;
            Instant end = first ? now.plus(timing.total()) : a.end();
            var updated = new Attempt(a.id(), a.task(), a.worker(), a.epoch(), "EXECUTING",
                    a.assigned(), a.acceptBy(), first ? now : a.accepted(), min(now.plus(timing.lease()), end),
                    first ? 0 : id(msg, "progressSeq"), (String) msg.fields().get("substep"),
                    first ? null : now, min(now.plus(timing.progress()), end), end);
            store.saveAttempt(a, updated, now, reason);
            store.audit(ctx.task(), updated, receipt, now, reason, a.state(), updated.state(), false);
        }
        return response(msg, decision);
    }
}
