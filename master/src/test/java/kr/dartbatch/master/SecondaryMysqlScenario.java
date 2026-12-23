package kr.dartbatch.master;

import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import javax.sql.DataSource;
import kr.dartbatch.common.PrimaryMessage;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.json.JsonMapper;
import static org.assertj.core.api.Assertions.*;
import static kr.dartbatch.master.DispatchWire.id;

final class SecondaryMysqlScenario {
    private static PrimaryMessage frame(PrimaryMessage job,String type) {
        var fields=new HashMap<>(job.fields());
        fields.keySet().retainAll(Set.of("version","stage","workerId","taskId","attemptId","leaseEpoch","inputHash"));
        fields.put("type",type);
        fields.put("messageId",UUID.randomUUID().toString());
        if(type.equals("SUBMIT")) {
            fields.put("artifactId",UUID.randomUUID().toString());
            fields.put("artifactHash","0".repeat(64));
        }
        return PrimaryMessage.create(fields,PrimaryMessage.Stage.SECONDARY);
    }

    private static void interruptWorker(SecondaryMaster master,SecondaryMaster.Runtime runtime,
                                        UUID key,byte[] token,PrimaryMessage job,Runnable revokeAfterAccept) throws Exception {
        var cmd=new ProcessBuilder(runtime.python().toString(),"-E","-s","-B","-X","utf8",
                runtime.host().toString(),"worker",runtime.sdk().toString(),runtime.root().toString(),"fixture");
        cmd.environment().keySet().removeIf(k->k.startsWith("TRIAL_") || k.startsWith("MYSQL"));
        var process=cmd.redirectError(ProcessBuilder.Redirect.DISCARD).start();
        try(var out=process.getOutputStream();var in=process.inputReader(java.nio.charset.StandardCharsets.UTF_8)) {
            out.write(job.encode());
            out.write('\n');
            out.flush();
            while(true) {
                var line=in.readLine();
                assertThat(line).isNotNull();
                var msg=PrimaryMessage.decode(line.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                        PrimaryMessage.Stage.SECONDARY);
                msg.requireReportFor(job);
                var reply=master.report(key,token,msg);
                assertThat(reply.fields()).containsEntry("decision","ACCEPTED");
                if(msg.kind()==PrimaryMessage.Kind.CHECKPOINT) {
                    assertThat(revokeAfterAccept).isNull();
                    break;
                }
                assertThat(msg.kind()).isIn(PrimaryMessage.Kind.ACCEPT,PrimaryMessage.Kind.PROGRESS);
                if(revokeAfterAccept!=null) {
                    assertThat(msg.kind()).isEqualTo(PrimaryMessage.Kind.ACCEPT);
                    revokeAfterAccept.run();
                }
                out.write(reply.encode());
                out.write('\n');
                out.flush();
                if(revokeAfterAccept!=null) {
                    var progress=PrimaryMessage.decode(in.readLine().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                            PrimaryMessage.Stage.SECONDARY);
                    progress.requireReportFor(job);
                    assertThat(progress.kind()).isEqualTo(PrimaryMessage.Kind.PROGRESS);
                    assertThat(master.report(key,token,progress).fields()).containsEntry("decision","STALE");
                    break;
                }
            }
        } finally {
            SecondaryMaster.terminate(process);
            assertThat(process.waitFor(10,TimeUnit.SECONDS)).isTrue();
        }
    }

    static void check(DataSource source,Path root,long first,ResultAccess.Snapshot parent) throws Exception {
        var sql=new JdbcTemplate(source);
        var json=new JsonMapper();
        var profile=new TreeMap<String,String>();
        json.readTree(Files.readAllBytes(root.resolve("profile.json"))).properties()
                .forEach(e->profile.put(e.getKey(),e.getValue().asString()));
        sql.update("""
                INSERT INTO dart_rule_release(stage,bundle_hash,bundle_ref,status,created_at,released_at)
                VALUES('SECONDARY',UNHEX(?),'profile.json','ACTIVE',UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))
                """,SecondaryMaster.profileHash(profile));
        var key=UUID.randomUUID();
        byte[] token=new byte[32];
        new java.security.SecureRandom().nextBytes(token);
        var auth=new WorkerAuth(Map.of(key,RuleCatalog.hash(token)));
        var ttl=Duration.ofMinutes(38);
        var timing=new PrimaryDispatcher.Timing(Duration.ofMinutes(2),ttl,ttl,ttl,Duration.ofSeconds(1),ttl);
        var policy=new Checkpoints.Policy("secondary-trial",Duration.ofMinutes(3),Duration.ofSeconds(1),3);
        boolean full="full-live".equals(System.getenv("SECONDARY_CASE"));
        var runtime=new SecondaryMaster.Runtime(root,Path.of(System.getenv("SECONDARY_PYTHON")),
                Path.of(full?"../scripts/live_secondary.py":"../scripts/secondary_host.py"),Path.of(System.getenv("SECONDARY_SDK")));
        var master=new SecondaryMaster(source,auth,timing,policy,runtime,ttl);
        var worker=master.workers().register(key,token).id();
        var access=new ResultAccess(source);
        var scenario=System.getenv("SECONDARY_CASE");
        boolean bundled="1".equals(System.getenv("SECONDARY_BUNDLED"));
        var lab=bundled?null:Path.of(System.getenv("SECONDARY_LAB"));
        boolean live="1".equals(System.getenv("SECONDARY_LIVE"));
        Callable<Long> prepare=()->master.prepare(first,2,"v1",profile,3);
        assertThatThrownBy(prepare::call).hasMessage("INPUT_BLOCKED");
        sql.update("UPDATE dart_document_version SET rights_scope=JSON_SET(rights_scope,'$.SECONDARY',CAST('true' AS JSON)) WHERE id=1");
        assertThat(master.pendingParents(0,10)).containsExactly(first);
        long task;
        try(var pool=Executors.newFixedThreadPool(2)) {
            var a=pool.submit(prepare);
            var b=pool.submit(prepare);
            task=a.get();
            assertThat(b.get()).isEqualTo(task);
        }
        assertThat(sql.queryForObject("""
                SELECT COUNT(*) FROM dart_refinement_task WHERE stage='SECONDARY' AND input_stage='PRIMARY'
                AND input_result_id=? AND input_validity_version=?
                """,Long.class,parent.result(),parent.validity())).isOne();
        assertThat(master.pendingParents(0,10)).isEmpty();
        var job=master.pull(key,token,worker).orElseThrow();
        assertThat(master.pull(key,token,worker).orElseThrow().encode()).isEqualTo(job.encode());
        var encoded=job.encode();
        assertThatThrownBy(()->PrimaryMessage.decode(encoded)).isInstanceOf(IllegalArgumentException.class);
        assertThat(master.revoke(task,0,"trial")).isFalse();
        var evidence=new TreeMap<String,Object>();
        evidence.put("case",scenario);
        evidence.put("live",live);
        if(bundled) {
            assertThat(live).isTrue();
            assertThat(scenario).isEqualTo("accept");
            evidence.put("runtime","bundled");
        }
        evidence.put("parent",parent.result());
        evidence.put("task",task);
        if(full) {
            assertThat(live).isTrue();
            var old=job;
            long oldTask=task;
            var models=Path.of(System.getenv("SECONDARY_MODELS"));
            var marker=root.resolve("secondary/work/"+id(old,"attemptId")+"/encoder-batch");
            try(var pool=Executors.newSingleThreadExecutor()) {
                var running=pool.submit(()->master.supervise(key,token,old,
                        List.of(lab.toString(),models.toString(),"revoke")));
                long until=System.nanoTime()+TimeUnit.MINUTES.toNanos(8);
                while(!Files.exists(marker) && !running.isDone() && System.nanoTime()<until) Thread.sleep(100);
                assertThat(marker).isRegularFile();
                assertThat(running.isDone()).isFalse();
                assertThat(master.revoke(oldTask,1,"trial")).isTrue();
                assertThatThrownBy(()->running.get(30,TimeUnit.SECONDS)).hasCauseInstanceOf(SecurityException.class);
            }
            assertThat(master.report(key,token,frame(old,"SUBMIT")).fields()).containsEntry("decision","STALE");
            assertThat(master.pull(key,token,worker)).isEmpty();
            assertThat(master.current(oldTask)).isEmpty();
            assertThat(access.current(first)).contains(parent);
            assertThat(sql.queryForObject("SELECT state FROM dart_refinement_attempt WHERE task_id=?",
                    String.class,oldTask)).isEqualTo("REVOKED");
            assertThat(sql.queryForObject("SELECT COUNT(*) FROM dart_checkpoint WHERE task_id=?",Long.class,oldTask)).isZero();
            evidence.put("revokedTask",oldTask);
            evidence.put("revokedAttempt",id(old,"attemptId"));
            Files.writeString(root.resolve("revoked.ok"),"REVOKED");
            // Explicit, isolated new policy generation. Never reopen a permanently revoked task.
            task=master.prepare(first,2,"v2",profile,3);
            assertThat(task).isNotEqualTo(oldTask);
            job=master.pull(key,token,worker).orElseThrow();
            assertThat(id(job,"taskId")).isEqualTo(task);
            assertThat(job.fields()).doesNotContainKey("resumeId");
            assertThat(job.fields().get("inputHash")).isNotEqualTo(old.fields().get("inputHash"));
            evidence.put("task",task);
            evidence.put("policy","v2");
        }
        if(full || scenario.equals("resume")) {
            var previous=job;
            if(full) {
                assertThatThrownBy(()->master.supervise(key,token,previous,
                        List.of(lab.toString(),System.getenv("SECONDARY_MODELS"),"crash")))
                        .isInstanceOf(java.io.IOException.class).hasMessage("SECONDARY_FRAME");
                assertThat(root.resolve("secondary/work/"+id(previous,"attemptId")+"/gemma-logits")).isRegularFile();
                assertThat(sql.queryForObject("""
                        SELECT COUNT(*) FROM dart_checkpoint WHERE task_id=? AND point='CP2' AND state='REUSABLE'
                        """,Long.class,task)).isOne();
                assertThat(sql.queryForObject("SELECT COUNT(*) FROM dart_checkpoint WHERE task_id=? AND point='CP3'",
                        Long.class,task)).isZero();
            } else interruptWorker(master,runtime,key,token,previous,null);
            assertThat(sql.update("""
                    UPDATE dart_refinement_attempt SET progress_due_at=UTC_TIMESTAMP(6)
                    WHERE task_id=? AND state='EXECUTING' AND lease_epoch=1
                    """,task)).isOne();
            assertThat(master.sweep(10,"trial")).isOne();
            long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(12);
            Optional<PrimaryMessage> replacement;
            do {
                Thread.sleep(150);
                replacement=master.pull(key,token,worker);
            } while(replacement.isEmpty() && System.nanoTime()<end);
            job=replacement.orElseThrow();
            assertThat(job.fields()).containsKey("resumeId").containsEntry("leaseEpoch",2L);
            assertThat(master.report(key,token,frame(previous,"SUBMIT")).fields()).containsEntry("decision","STALE");
            evidence.put("resumedFrom",id(previous,"attemptId"));
        }
        evidence.put("attempt",id(job,"attemptId"));
        if(Set.of("revoke","scope").contains(scenario)) {
            long currentTask=task;
            interruptWorker(master,runtime,key,token,job,()->{
                if(scenario.equals("scope")) {
                    sql.update("UPDATE dart_document_version SET rights_scope=JSON_REMOVE(rights_scope,'$.SECONDARY') WHERE id=1");
                    assertThat(master.sweep(10,"trial")).isPositive();
                } else {
                    assertThat(master.revoke(currentTask,1,"trial")).isTrue();
                    assertThat(master.revoke(currentTask,1,"trial")).isFalse();
                }
            });
            var late=frame(job,"SUBMIT");
            var receipt=master.report(key,token,late);
            assertThat(receipt.fields()).containsEntry("decision","STALE");
            assertThat(master.report(key,token,late).encode()).isEqualTo(receipt.encode());
            assertThat(access.current(first)).contains(parent);
            evidence.put("late","STALE");
        } else {
            var submit=bundled?master.runBundled(key,token,job,Path.of(System.getenv("SECONDARY_MODELS")))
                    :live?master.runLocal(key,token,job,lab,Path.of(System.getenv("SECONDARY_MODELS")))
                    :master.supervise(key,token,job,List.of("fixture"));
            assertThat(submit.kind()).as("worker error %s",submit.fields().get("errorCode"))
                    .isEqualTo(PrimaryMessage.Kind.SUBMIT);
            assertThat(master.report(key,token,submit).fields()).containsEntry("decision","ACCEPTED");
            assertThat(master.current(task)).isEmpty();
            var restart=new SecondaryMaster(source,auth,timing,policy,runtime,ttl);
            var ticket=restart.checkpoints().ticket(id(job,"attemptId")).orElseThrow();
            if(scenario.equals("contend")) {
                var gate=new CyclicBarrier(2);
                try(var pool=Executors.newFixedThreadPool(2)) {
                    var adoption=pool.submit(()->restart.checkpoints().verify(ticket,target->{
                        var review=restart.review(target);
                        assertThat(review.verdict()).isEqualTo(Checkpoints.Verdict.PASSED);
                        try { gate.await(30,TimeUnit.SECONDS); }
                        catch(Exception error) { throw new IllegalStateException(error); }
                        return review;
                    }));
                    var block=pool.submit(()->{
                        gate.await(30,TimeUnit.SECONDS);
                        return access.block(parent.result(),parent.validity(),"WITHDRAWN","trial");
                    });
                    assertThat(block.get(45,TimeUnit.SECONDS)).isTrue();
                    var decision=adoption.get(45,TimeUnit.SECONDS);
                    assertThat(decision.outcome()).isIn(Checkpoints.Outcome.STALE,Checkpoints.Outcome.BLOCKED,
                            Checkpoints.Outcome.ADOPTED);
                    assertThat(restart.current(task)).isEmpty();
                    assertThat(sql.queryForObject("SELECT COUNT(*) FROM dart_refinement_result WHERE validity='VALID'",
                            Long.class)).isZero();
                    evidence.put("outcome",decision.outcome());
                    if(decision.outcome()==Checkpoints.Outcome.ADOPTED) evidence.put("adopted",decision.resultId());
                    assertThat(access.deliver(10,n->true)).isEqualTo(evidence.containsKey("adopted")?2:1);
                }
            } else if(scenario.equals("race")) {
                var decision=restart.checkpoints().verify(ticket,target->{
                    var review=restart.review(target);
                    assertThat(review.verdict()).isEqualTo(Checkpoints.Verdict.PASSED);
                    assertThat(access.block(parent.result(),parent.validity(),"WITHDRAWN","trial")).isTrue();
                    return review;
                });
                assertThat(decision.outcome()).isIn(Checkpoints.Outcome.STALE,Checkpoints.Outcome.BLOCKED);
                assertThat(sql.queryForObject("SELECT state FROM dart_verification_attempt WHERE id=?",
                        String.class,ticket.id())).isEqualTo("REVOKED");
                evidence.put("verification","REVOKED");
            } else {
                try(var context=new AnnotationConfigApplicationContext(PrimaryDispatcherTest.BatchConfig.class)){
                    var batch=MasterJobs.verifySecondary(context.getBean(JobRepository.class),restart,10);
                    for(int i=0;i<2;i++) assertThat(context.getBean(JobOperator.class).start(batch,
                            new JobParametersBuilder().addString("runId",UUID.randomUUID().toString()).toJobParameters())
                            .getStatus()).isEqualTo(BatchStatus.COMPLETED);
                }
                var adopted=restart.current(task).orElseThrow();
                assertThat(restart.checkpoints().verify(ticket,t->{throw new AssertionError();}).resultId())
                        .isEqualTo(adopted.result());
                assertThat(adopted.artifactHash()).isEqualTo(submit.fields().get("artifactHash"));
                assertThat(sql.queryForObject("SELECT COUNT(*) FROM dart_refinement_result WHERE stage='SECONDARY'",Long.class)).isOne();
                assertThat(access.current(first)).contains(parent);
                evidence.put("adopted",adopted);
                if(full) {
                    assertThat(sql.queryForObject("""
                            SELECT COUNT(*) FROM dart_refinement_result r JOIN dart_refinement_task t ON r.task_id=t.id
                            JOIN dart_refinement_attempt a ON r.attempt_id=a.id AND a.task_id=t.id
                            JOIN dart_checkpoint c ON c.id=a.resume_checkpoint_id AND c.task_id=t.id
                            JOIN dart_refinement_attempt prior ON prior.id=c.attempt_id
                            JOIN dart_verification_attempt v ON v.id=r.verification_id AND v.attempt_id=a.id
                            WHERE r.id=? AND t.id=? AND t.policy_version='v2' AND t.input_result_id=?
                            AND t.input_validity_version=? AND t.status='DONE' AND t.is_current=1
                            AND a.id=? AND a.lease_epoch=2 AND a.state='SUCCEEDED' AND v.state='PASSED'
                            AND prior.state='TIMED_OUT' AND prior.lease_epoch=1 AND prior.id=? AND c.point='CP2'
                            """,Long.class,adopted.result(),task,parent.result(),parent.validity(),id(job,"attemptId"),
                            evidence.get("resumedFrom"))).isOne();
                    assertThat(sql.queryForObject("SELECT COUNT(*) FROM dart_refinement_result",Long.class)).isEqualTo(2);
                    assertThat(sql.queryForObject("""
                            SELECT COUNT(*) FROM dart_recovery_event WHERE checkpoint_point='CP4' AND result_id=?
                            """,Long.class,adopted.result())).isOne();
                    evidence.put("primaryCache",false);
                    evidence.put("primaryEpoch",2);
                    evidence.put("secondaryEpoch",2);
                }
                if(scenario.equals("expire")) {
                    sql.update("UPDATE dart_document_version SET rights_scope=JSON_REMOVE(rights_scope,'$.SECONDARY') WHERE id=1");
                    assertThat(restart.current(task)).isEmpty();
                    assertThat(restart.sweep(10,"trial")).isOne();
                    assertThat(restart.sweep(10,"trial")).isZero();
                    assertThat(access.current(first)).contains(parent);
                    assertThat(access.deliver(10,n->true)).isOne();
                    assertThat(restart.checkpoints().verify(ticket,t->{throw new AssertionError();}).outcome())
                            .isEqualTo(Checkpoints.Outcome.BLOCKED);
                    evidence.put("expired",true);
                }
                if(scenario.equals("withdraw")) {
                    assertThat(access.block(parent.result(),parent.validity(),"WITHDRAWN","trial")).isTrue();
                    assertThat(access.block(parent.result(),parent.validity(),"WITHDRAWN","trial")).isFalse();
                    assertThat(restart.current(task)).isEmpty();
                    var notices=new ArrayList<ResultAccess.Notice>();
                    assertThat(access.deliver(10,notices::add)).isEqualTo(2);
                    assertThat(notices).extracting(ResultAccess.Notice::result)
                            .containsExactlyInAnyOrder(parent.result(),adopted.result());
                    assertThat(notices).allMatch(n->n.version()==2);
                    assertThat(access.deliver(10,n->true)).isZero();
                    evidence.put("withdrawn",true);
                }
            }
        }
        if(!evidence.containsKey("adopted")) {
            assertThat(master.current(task)).isEmpty();
            assertThat(sql.queryForObject("SELECT COUNT(*) FROM dart_refinement_result WHERE stage='SECONDARY'",Long.class)).isZero();
            assertThat(sql.queryForObject("SELECT state FROM dart_refinement_attempt WHERE task_id=?",String.class,task))
                    .isEqualTo("REVOKED");
        }
        Files.write(root.resolve("secondary-check.json"),json.writeValueAsBytes(evidence));
    }
}
