package kr.dartbatch.master;

import java.io.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import javax.sql.DataSource;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.common.PrimaryMessage.Stage;
import tools.jackson.databind.json.JsonMapper;
import static kr.dartbatch.master.DispatchWire.id;

/** Trusted master-side adapter. Only the worker wire crosses the process boundary. */
public final class SecondaryMaster {
    public record Runtime(Path root,Path python,Path host,Path sdk) {
        public Runtime {
            root=root.toAbsolutePath().normalize();
            python=python.toAbsolutePath().normalize();
            host=host.toAbsolutePath().normalize();
            sdk=sdk.toAbsolutePath().normalize();
        }
    }

    private final JdbcDispatchStore db,first;
    private final ResultAccess primary,secondary;
    private final WorkerRegistry workers;
    private final SecondaryArtifacts artifacts;
    private final PrimaryDispatcher dispatcher;
    private final Recovery recovery;

    public SecondaryMaster(DataSource source,WorkerAuth auth,PrimaryDispatcher.Timing timing,
                           Checkpoints.Policy policy,Runtime runtime,Duration ttl) {
        this(source,auth,timing,policy,runtime,ttl,ttl);
    }

    SecondaryMaster(DataSource source,WorkerAuth auth,PrimaryDispatcher.Timing timing,
                    Checkpoints.Policy policy,Runtime runtime,Duration ttl,Duration grace) {
        first=new JdbcDispatchStore(source);
        db=new JdbcDispatchStore(source,Stage.SECONDARY);
        primary=new ResultAccess(source);
        secondary=new ResultAccess(source,Stage.SECONDARY);
        workers=new WorkerRegistry(db,auth,ttl,grace);
        artifacts=new SecondaryArtifacts(runtime,db);
        dispatcher=new PrimaryDispatcher(db,auth,timing,new Checkpoints.Config(policy,artifacts));
        recovery=new Recovery(dispatcher,Set.of());
    }

    public static String profileHash(Map<String,String> profile) {
        return RuleCatalog.hash(new JsonMapper().writeValueAsBytes(new TreeMap<>(profile)));
    }

    public long prepare(long primaryTask,long release,String policy,Map<String,String> profile,long limit) {
        var frozen=Map.copyOf(profile);
        var parent=primary.current(primaryTask).orElseThrow(()->new IllegalStateException("NO_CURRENT_PRIMARY"));
        var input=first.atomic(()->first.lockTask(primaryTask).input());
        if(!input.fingerprint().equals(parent.inputHash())) throw new IllegalStateException("PRIMARY_CHANGED");
        var source=db.atomic(()->db.lockSource(parent.version(),release));
        if(source==null || !source.eligible() || !source.bundle().equals(profileHash(frozen))
                || source.parent().result()!=parent.result() || source.parent().validity()!=parent.validity())
            throw new IllegalStateException("INPUT_BLOCKED");
        // Projection is outside locks. prepare rechecks the entire pinned lineage under lock.
        return dispatcher.prepare(artifacts.seal(input,parent,release,policy,frozen,limit));
    }

    /** Discover eligible parents by keyset. Recheck every candidate at CP0. */
    public List<Long> pendingParents(long after,int limit) {
        if(after<0 || limit<1 || limit>1000) throw new IllegalArgumentException();
        return db.jdbc.queryForList("""
                SELECT t.id FROM dart_refinement_task t
                JOIN dart_refinement_result p ON p.task_id=t.id AND p.stage='PRIMARY' AND p.validity='VALID'
                JOIN dart_document_version v ON v.id=t.version_id
                JOIN dart_report r ON r.id=v.report_id AND r.current_version_id=v.id AND r.state='VALID'
                WHERE t.stage='PRIMARY' AND t.is_current=1 AND t.status='DONE' AND t.id>?
                AND v.rights_state='ALLOWED' AND (v.rights_until IS NULL OR v.rights_until>UTC_TIMESTAMP(6))
                AND JSON_EXTRACT(v.rights_scope,'$.SECONDARY')=CAST('true' AS JSON)
                AND JSON_EXTRACT(v.rights_scope,'$.PRIMARY')=CAST('true' AS JSON)
                AND NOT EXISTS (SELECT 1 FROM dart_refinement_task s WHERE s.stage='SECONDARY'
                  AND s.version_id=t.version_id AND (s.is_current=1 OR
                    (s.input_result_id=p.id AND s.input_validity_version=p.validity_version)))
                ORDER BY t.id LIMIT ?
                """,Long.class,after,limit);
    }

    PrimaryDispatcher networkDispatcher() { return dispatcher; }
    public WorkerRegistry workers() { return workers; }
    public Optional<ResultAccess.Snapshot> current(long task) { return secondary.current(task); }
    public int sweep(int limit,String destination) {
        if(!destination.matches("[A-Za-z0-9_.-]{1,64}")) throw new IllegalArgumentException();
        int changed=workers.scan(limit)+recovery.sweep(limit);
        for(var candidate:db.suspectInputs(limit,true)) {
            if(db.atomic(()->{
                var ctx=dispatcher.lock(candidate);
                if(!ctx.task().current() || !ctx.task().status().equals("DONE") || ctx.valid(db.now())) return false;
                SecondaryRevocation.retire(db,ctx.task(),"INPUT_BLOCKED",destination);
                return true;
            })) changed++;
        }
        return changed;
    }
    public List<Checkpoints.Decision> verifyOpen(int limit) { return recovery.verifyOpen(limit,artifacts::verify); }
    CheckpointCoordinator checkpoints() { return dispatcher.checkpoints(); }
    Checkpoints.Review review(Checkpoints.Target t) { return artifacts.verify(t); }

    /** Terminal withdrawal of a particular generation. A stale command cannot revoke its successor. */
    public boolean revoke(long task,long expectedEpoch,String destination) {
        if(!destination.matches("[A-Za-z0-9_.-]{1,64}")) throw new IllegalArgumentException();
        return db.atomic(()->{
            if(db.route(task)==null) return false;
            var t=dispatcher.lock(new DispatchStore.Candidate(task,0)).task();
            if(!t.current() || t.epoch()!=expectedEpoch) return false;
            SecondaryRevocation.retire(db,t,"MASTER_REVOKED",destination);
            return true;
        });
    }

    public Optional<PrimaryMessage> pull(UUID key,byte[] token,long worker) {
        return dispatcher.pull(key,token,worker).filter(job->{
            if(!job.fields().containsKey("resumeId")) artifacts.bind(job,null);
            return authorized(job);
        });
    }

    public PrimaryMessage report(UUID key,byte[] token,PrimaryMessage message) {
        return dispatcher.report(key,token,message);
    }

    private boolean authorized(PrimaryMessage job) { return authorized(job,true); }

    private boolean authorized(PrimaryMessage job,boolean starting) {
        return db.atomic(()->{
            var ctx=dispatcher.lock(new DispatchStore.Candidate(id(job,"taskId"),id(job,"attemptId")));
            return ctx.live() && ctx.attempt().worker()==id(job,"workerId")
                    && ctx.attempt().epoch()==id(job,"leaseEpoch") && !dispatcher.reap(ctx,db.now())
                    && (!starting || ctx.attempt().state().equals("ASSIGNED") && Arrays.equals(job.encode(),DispatchWire.assignment(ctx.task(),ctx.attempt(),
                            db.resumed(ctx.attempt().id())).encode()));
        });
    }

    /** Supervise the offline runtime packaged with the pinned secondary worker. */
    public PrimaryMessage runBundled(UUID key,byte[] token,PrimaryMessage job,Path models)
            throws IOException,InterruptedException {
        return supervise(key,token,job,List.of("bundled",models.toAbsolutePath().toString()));
    }

    public PrimaryMessage runLocal(UUID key,byte[] token,PrimaryMessage job,Path lab,Path models)
            throws IOException,InterruptedException {
        return supervise(key,token,job,List.of(lab.toAbsolutePath().toString(),models.toAbsolutePath().toString()));
    }

    PrimaryMessage supervise(UUID key,byte[] token,PrimaryMessage job,List<String> config)
            throws IOException,InterruptedException {
        long worker=id(job,"workerId");
        if(workers.heartbeat(key,token,worker).availability()!=WorkerRegistry.Availability.AVAILABLE)
            throw WorkerAuth.denied();
        if(!authorized(job)) throw WorkerAuth.denied();
        var builder=artifacts.command("worker");
        builder.command().addAll(config);
        var child=builder.start();
        var reader=Executors.newSingleThreadExecutor();
        try {
            var out=child.getOutputStream();
            var in=child.getInputStream();
            send(out,job);
            while(true) {
                var line=reader.submit(()->readFrame(in));
                PrimaryMessage msg;
                while(true) {
                    try { msg=line.get(2,TimeUnit.SECONDS); break; }
                    catch(TimeoutException wait) {
                        if(!authorized(job,false)) throw WorkerAuth.denied();
                        if(workers.heartbeat(key,token,worker).availability()!=WorkerRegistry.Availability.AVAILABLE)
                            throw WorkerAuth.denied();
                    } catch(ExecutionException bad) { throw new IOException("SECONDARY_FRAME",bad.getCause()); }
                }
                msg.requireReportFor(job);
                var receipt=report(key,token,msg);
                send(out,receipt);
                if(!"ACCEPTED".equals(receipt.fields().get("decision"))) throw WorkerAuth.denied();
                if(msg.kind()==PrimaryMessage.Kind.SUBMIT || msg.kind()==PrimaryMessage.Kind.ERROR) {
                    if(!child.waitFor(45,TimeUnit.SECONDS) || child.exitValue()!=0)
                        throw new IOException("SECONDARY_EXIT");
                    return msg;
                }
            }
        } finally {
            terminate(child);
            reader.shutdownNow();
        }
    }

    // A Windows venv launcher can own a second interpreter. Stop that interpreter too.
    static void terminate(Process child) {
        if(!child.isAlive()) return;
        var tree=child.descendants().toList();
        for(var descendant:tree.reversed()) if(descendant.isAlive()) descendant.destroyForcibly();
        if(child.isAlive()) child.destroyForcibly();
    }

    private static void send(OutputStream out,PrimaryMessage msg) throws IOException {
        out.write(msg.encode());
        out.write('\n');
        out.flush();
    }

    private static PrimaryMessage readFrame(InputStream in) throws IOException {
        var buffer=new ByteArrayOutputStream();
        while(buffer.size()<=4096) {
            int value=in.read();
            if(value<0) throw new EOFException("SECONDARY_DISCONNECTED");
            if(value=='\n') return PrimaryMessage.decode(buffer.toByteArray(),Stage.SECONDARY);
            buffer.write(value);
        }
        throw new IOException("FRAME_LIMIT");
    }
}
