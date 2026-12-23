package kr.dartbatch.master;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.json.JsonMapper;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.Checkpoints.*;
import static org.assertj.core.api.Assertions.*;

class IsolatedMysqlIT {
    private static boolean live() { return "full-live".equals(System.getenv("SECONDARY_CASE")); }

    private static void stopAtCheckpoint(Path root, PrimaryDispatcher master, UUID key, byte[] token,
                                         long worker, PrimaryMessage job) throws Exception {
        var entry=live()?Path.of("../scripts/live_primary.py"):PrimaryInteropTest.PRIMARY.resolve("worker.py");
        var builder = new ProcessBuilder("python","-E","-s","-B",entry.toString(),
                root.toString(),""+worker,"--checkpoints");
        builder.environment().keySet().removeIf(k->k.startsWith("TRIAL_") || k.startsWith("MYSQL")
                || (!live() && (k.startsWith("STRATA_") || k.startsWith("PRIMARY_"))) || k.equals("DART_API_KEY"));
        var process = builder.start();
        try (var out = process.outputWriter(StandardCharsets.UTF_8);var in = process.inputReader(StandardCharsets.UTF_8)) {
            out.write(new String(job.encode(),StandardCharsets.UTF_8)+"\n");
            out.flush();
            for (var kind : List.of("ACCEPT","PROGRESS","CHECKPOINT")) {
                var msg = PrimaryMessage.decode(in.readLine().getBytes(StandardCharsets.UTF_8));
                msg.requireReportFor(job);
                assertThat(msg.kind().name()).isEqualTo(kind);
                var receipt = master.report(key,token,msg);
                assertThat(receipt.fields().get("decision")).as(kind).isEqualTo("ACCEPTED");
                if (kind.equals("CHECKPOINT")) {
                    if(live()) {
                        out.write(new String(receipt.encode(),StandardCharsets.UTF_8)+"\n");
                        out.flush();
                        long until=System.nanoTime()+TimeUnit.MINUTES.toNanos(8);
                        while(!Files.exists(root.resolve("primary-token")) && process.isAlive() && System.nanoTime()<until)
                            Thread.sleep(50);
                        assertThat(root.resolve("primary-token")).isRegularFile();
                        assertThat(process.isAlive()).isTrue();
                    }
                    // Synthetic loss before receipt, live loss on the first model token.
                    process.destroyForcibly();
                    assertThat(process.waitFor(10,TimeUnit.SECONDS)).isTrue();
                    return;
                }
                out.write(new String(receipt.encode(),StandardCharsets.UTF_8)+"\n");
                out.flush();
            }
        } finally { if(process.isAlive()) process.destroyForcibly(); }
    }

    @Test @Timeout(3000)
    void adoptAndCheck() throws Exception {
        var root=Path.of(System.getenv("TRIAL_ROOT"));
        var name=System.getenv("TRIAL_DB");
        var port=Integer.parseInt(System.getenv("TRIAL_PORT"));
        assertThat(name).matches("dart_test_[a-f0-9]{32}");
        assertThat(port).isBetween(1024,65535).isNotIn(3306,33060);
        var data=new DriverManagerDataSource("jdbc:mysql://127.0.0.1:"+port+"/"+name+
                "?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&connectTimeout=5000",
                "trial",System.getenv("TRIAL_PASSWORD"));
        var sql=new JdbcTemplate(data);
        assertThat(Path.of(sql.queryForObject("SELECT @@datadir",String.class)).toRealPath()
                .startsWith(root.toRealPath())).isTrue();
        Path binding;
        try(var list=Files.list(root.resolve("bindings"))) { binding=list.findFirst().orElseThrow(); }
        var json=new JsonMapper();
        var bytes=Files.readAllBytes(binding.resolve("manifest.json"));
        var m=json.readTree(bytes);
        var meta=m.get("metadata");
        var input=new PrimaryDispatcher.Input(meta.get("corp_code").asString(),1,meta.get("content_hash").asString(),
                1,1,m.get("bundle").asString(),"v1",UUID.fromString(binding.getFileName().toString()),RuleCatalog.hash(bytes),3);
        sql.update("""
                INSERT INTO dart_report(corp_code,receipt_no,report_name,kind,change_type,state,updated_at)
                VALUES(?,?,?,?,'ORIGINAL','PENDING',UTC_TIMESTAMP(6))
                """,input.corp(),meta.get("rcept_no").asString(),meta.get("report_nm").asString(),meta.get("kind").asString());
        sql.update("""
                INSERT INTO dart_document_version(corp_code,report_id,content_hash,archive_hash,original_ref,
                rights_state,rights_version,rights_ref,rights_scope,rights_checked_at,created_at)
                VALUES(?,1,UNHEX(?),UNHEX(?),?,'ALLOWED',1,'TEST_ONLY',
                JSON_OBJECT('PRIMARY',CAST('true' AS JSON)),UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                """,input.corp(),input.content(),meta.get("archive_hash").asString(),input.manifest().toString());
        sql.update("UPDATE dart_report SET current_version_id=1,state='VALID' WHERE id=1");
        sql.update("""
                INSERT INTO dart_rule_release(stage,bundle_hash,bundle_ref,status,created_at,released_at)
                VALUES('PRIMARY',UNHEX(?),'rules.json','ACTIVE',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                """,input.bundle());
        var key=UUID.randomUUID();
        byte[] token=new byte[32];
        new java.security.SecureRandom().nextBytes(token);
        var auth=new WorkerAuth(Map.of(key,RuleCatalog.hash(token)));
        var limit=Duration.ofMinutes(12);
        var registry=new WorkerRegistry(data,auth,limit,limit);
        var id=registry.register(key,token).id();
        var vault=new PrimaryArtifacts(root,root.resolve("vault"),"python",PrimaryInteropTest.PRIMARY);
        var config=new Config(new Policy("trial",limit,Duration.ofSeconds(1),3),vault);
        var timing=new PrimaryDispatcher.Timing(Duration.ofSeconds(40),limit,limit,limit,Duration.ofSeconds(1),limit);
        var master=new PrimaryDispatcher(data,auth,timing,config);
        long task=master.prepare(input);
        assertThat(master.prepare(input)).isEqualTo(task);
        boolean recover=live() || "recover".equals(System.getenv("TRIAL_MODE"));
        PrimaryMessage previous=null;
        if (recover) {
            var owner=new PrimaryDispatcher(data,auth,timing,config);
            var job=owner.pull(key,token,id).orElseThrow();
            previous=job;
            assertThat(owner.pull(key,token,id).orElseThrow().encode()).isEqualTo(job.encode());
            stopAtCheckpoint(root,owner,key,token,id,job);
            // Advance only the isolated attempt's progress deadline. Lease and run limit stay live.
            assertThat(sql.update("""
                    UPDATE dart_refinement_attempt SET progress_due_at=UTC_TIMESTAMP(6)
                    WHERE task_id=? AND state='EXECUTING' AND lease_epoch=1
                    """, task)).isOne();
            registry.heartbeat(key,token,id);
            assertThat(master.scan(10)).isOne();
            assertThat(master.scan(10)).isZero();
            assertThat(sql.queryForObject("SELECT failure_count FROM dart_refinement_task WHERE id=?",Long.class,task)).isOne();
            assertThat(sql.queryForObject("SELECT state FROM dart_refinement_attempt WHERE task_id=?",String.class,task))
                    .isEqualTo("TIMED_OUT");
            long deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10);
            while (Boolean.FALSE.equals(sql.queryForObject("""
                    SELECT next_retry_at<=UTC_TIMESTAMP(6) FROM dart_refinement_task
                    WHERE id=? AND status='FAILED' AND is_current=1
                    """,Boolean.class,task))) {
                if (System.nanoTime()>=deadline) fail("retry deadline was not reached");
                Thread.sleep(50);
            }
        }
        var assignment=master.pull(key,token,id).orElseThrow();
        if (recover) {
            assertThat(assignment.fields()).containsKey("resumeId").containsEntry("leaseEpoch",2L);
            var late=new HashMap<>(previous.fields());
            late.keySet().retainAll(Set.of("version","stage","workerId","taskId","attemptId","leaseEpoch","inputHash"));
            late.put("type","SUBMIT");
            late.put("messageId",UUID.randomUUID().toString());
            late.put("artifactId",UUID.randomUUID().toString());
            late.put("artifactHash","1".repeat(64));
            var old=PrimaryMessage.create(late);
            var stale=master.report(key,token,old);
            assertThat(stale.fields().get("decision")).isEqualTo("STALE");
            assertThat(master.report(key,token,old).encode()).isEqualTo(stale.encode());
            assertThat(sql.queryForObject("SELECT failure_count FROM dart_refinement_task WHERE id=?",Long.class,task)).isOne();
        }
        var builder=new ProcessBuilder("python","-E","-s","-B",PrimaryInteropTest.PRIMARY.resolve("worker.py").toString(),
                root.toString(),""+id,"--checkpoints");
        builder.environment().keySet().removeIf(k->k.startsWith("TRIAL_") || k.startsWith("MYSQL") || k.equals("DART_API_KEY"));
        var child=builder.start();
        try (var out=child.outputWriter(StandardCharsets.UTF_8);var in=child.inputReader(StandardCharsets.UTF_8)) {
            out.write(new String(assignment.encode(),StandardCharsets.UTF_8)+"\n");
            out.flush();
            for(String kind:recover ? List.of("ACCEPT","PROGRESS","PROGRESS","SUBMIT")
                    : List.of("ACCEPT","PROGRESS","CHECKPOINT","PROGRESS","SUBMIT")){
                var line=in.readLine();
                assertThat(line).isNotNull();
                var msg=PrimaryMessage.decode(line.getBytes(StandardCharsets.UTF_8));
                msg.requireReportFor(assignment);
                assertThat(msg.kind().name()).as("worker error %s",msg.fields().get("errorCode")).isEqualTo(kind);
                var reply=master.report(key,token,msg);
                assertThat(reply.fields().get("decision")).isEqualTo("ACCEPTED");
                if(kind.equals("SUBMIT")) assertThat(master.report(key,token,msg).encode()).isEqualTo(reply.encode());
                out.write(new String(reply.encode(),StandardCharsets.UTF_8)+"\n");
                out.flush();
            }
            assertThat(child.waitFor(15,TimeUnit.SECONDS)).isTrue();
            assertThat(child.exitValue()).isZero();
        } finally { if(child.isAlive()) child.destroyForcibly(); }
        var access=new ResultAccess(data);
        assertThat(access.current(task)).isEmpty();
        if ("race".equals(System.getenv("TRIAL_MODE"))) {
            var gate = new java.util.concurrent.CyclicBarrier(2);
            var ticket = master.checkpoints().ticket(DispatchWire.id(assignment,"attemptId")).orElseThrow();
            java.util.concurrent.Callable<Decision> contender = () -> master.checkpoints().verify(ticket, target -> {
                var verdict = vault.verify(target);
                try { gate.await(20,TimeUnit.SECONDS); } catch(Exception e) { throw new IllegalStateException(e); }
                return verdict;
            });
            try (var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
                var left = pool.submit(contender);
                var right = pool.submit(contender);
                assertThat(left.get().outcome()).isEqualTo(Outcome.ADOPTED);
                assertThat(right.get()).isEqualTo(left.get());
            }
        }
        try(var context=new AnnotationConfigApplicationContext(PrimaryDispatcherTest.BatchConfig.class)){
            var recovery=new Recovery(new PrimaryDispatcher(data,auth,timing,config),Set.of());
            var job=MasterJobs.verify(context.getBean(JobRepository.class),recovery,10,vault::verify);
            for(int i=0;i<2;i++) assertThat(context.getBean(JobOperator.class).start(job,
                    new JobParametersBuilder().addString("runId",UUID.randomUUID().toString()).toJobParameters())
                    .getStatus()).isEqualTo(BatchStatus.COMPLETED);
        }
        assertThat(sql.queryForObject("SELECT COUNT(*) FROM dart_refinement_result",Long.class)).isOne();
        var result=access.current(task).orElseThrow();
        assertThat(result.inputHash()).isEqualTo(input.fingerprint());
        if ("secondary".equals(System.getenv("TRIAL_MODE"))) {
            if(live()) {
                assertThat(System.getenv("PRIMARY_DISABLE_CACHE")).isEqualTo("1");
                try(var paths=Files.walk(root.resolve("attempts"))) {
                    assertThat(paths.noneMatch(p->p.getFileName().toString().equals("cache"))).isTrue();
                }
                assertThat(Files.size(root.resolve("vault").resolve(result.artifactHash()).resolve("model.jsonl"))).isPositive();
                assertThat(sql.queryForObject("""
                        SELECT COUNT(*) FROM dart_refinement_result r JOIN dart_refinement_attempt a ON a.id=r.attempt_id
                        WHERE r.task_id=? AND a.lease_epoch=2 AND a.state='SUCCEEDED' AND a.resume_checkpoint_id IS NOT NULL
                        """,Long.class,task)).isOne();
                Files.write(root.resolve("primary-ready"),json.writeValueAsBytes(result));
                long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(50);
                while(!Files.exists(root.resolve("engine-stopped")) && System.nanoTime()<until) Thread.sleep(100);
                assertThat(root.resolve("engine-stopped")).isRegularFile();
            }
            SecondaryMysqlScenario.check(data,root,task,result);
            Files.write(root.resolve("snapshot.json"),json.writeValueAsBytes(result));
            return;
        }
        if ("block".equals(System.getenv("TRIAL_MODE"))) {
            sql.update("UPDATE dart_document_version SET rights_state='REVOKED' WHERE id=1");
            assertThat(access.current(task)).isEmpty();
            assertThat(access.block(result.result(),result.validity(),"REVOKED","trial")).isTrue();
            assertThat(access.block(result.result(),result.validity(),"REVOKED","trial")).isFalse();
            var sent=new ArrayList<ResultAccess.Notice>();
            assertThat(access.deliver(2,n->{sent.add(n);return false;})).isZero();
            sql.update("UPDATE dart_recovery_event SET due_at=UTC_TIMESTAMP(6) WHERE event_type='NOTIFY_REQUIRED'");
            assertThat(access.deliver(2,sent::add)).isOne();
            assertThat(sent.get(1)).isEqualTo(sent.getFirst());
            assertThat(access.deliver(2,sent::add)).isZero();
            assertThat(access.current(task)).isEmpty();
            Files.writeString(root.resolve("blocked.ok"),"BLOCKED");
        } else {
            assertThat(access.current(task)).contains(result);
            Files.write(root.resolve("snapshot.json"),json.writeValueAsBytes(result));
        }
    }
}
