package kr.dartbatch.master;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.Checkpoints.*;

import static org.assertj.core.api.Assertions.*;

@Timeout(40)
class PrimaryInteropTest {
    static final Path PRIMARY = Path.of("..","slave","primary").toAbsolutePath().normalize();
    static final JsonMapper JSON = new JsonMapper();
    @TempDir Path root;

    private Process python(String... args) throws IOException {
        var command = new ArrayList<>(List.of("python","-E","-s","-B"));
        Collections.addAll(command,args);
        var builder = new ProcessBuilder(command).directory(PRIMARY.toFile());
        builder.environment().keySet().removeIf(k -> k.startsWith("STRATA_") || k.startsWith("PRIMARY_"));
        return builder.start();
    }

    private String setup(String code) throws Exception {
        var child = python("-c","from pathlib import Path\nimport sys\nroot=Path(sys.argv[1])\n"+code,root.toString());
        try {
            assertThat(child.waitFor(10, TimeUnit.SECONDS)).isTrue();
            assertThat(child.exitValue()).as(new String(child.getErrorStream().readAllBytes(), StandardCharsets.UTF_8)).isZero();
            return child.inputReader(StandardCharsets.UTF_8).readLine();
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
    }

    @Test
    void realWorkerResumesOnNewLeaseAndHandsOffToMasterVerification() throws Exception {
        var example = PrimaryMessage.decode(setup("""
                from test_worker import binding
                print(binding(root).decode())
                """).getBytes(StandardCharsets.UTF_8));
        var uuid = UUID.fromString((String)example.fields().get("manifestId"));
        byte[] m = Files.readAllBytes(root.resolve("bindings").resolve(uuid.toString()).resolve("manifest.json"));
        var manifest = JSON.readTree(m);
        var input = new PrimaryDispatcher.Input("00000123",2,manifest.path("metadata").path("content_hash").asString(),
                1,1,manifest.path("bundle").asString(),"v1",uuid,RuleCatalog.hash(m),2);
        assertThat(input.fingerprint()).isEqualTo(example.fields().get("inputHash"));
        var db = new DispatchMemory();
        db.time = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        db.source = new DispatchStore.Source(input.corp(),1,input.content(),input.bundle(),true,db.now(),null,false);
        var key = UUID.randomUUID();
        byte[] token = new byte[32];
        var auth = new WorkerAuth(Map.of(key,RuleCatalog.hash(token)));
        var duration = Duration.ofMinutes(1);
        var registry = new WorkerRegistry(db,auth,duration,duration);
        registry.register(key,token);
        var vault = new PrimaryArtifacts(root,root.resolve("vault"),"python",PRIMARY);
        var master = new PrimaryDispatcher(db,auth,
                new PrimaryDispatcher.Timing(duration,duration,duration,duration,duration,duration),
                new Config(new Policy("master",duration,duration,3),vault));
        master.prepare(input);
        var first = master.pull(key,token,1).orElseThrow();
        exchange(master,key,token,first,List.of("ACCEPT","PROGRESS","CHECKPOINT"),true);
        var mid = db.checkpoint(1,"CP2");
        assertThat(mid.state()).isEqualTo("REUSABLE");
        db.time = db.time.plusSeconds(50);
        registry.heartbeat(key,token,1);
        db.time = db.time.plusSeconds(10);
        assertThat(master.scan(10)).isOne();
        db.time = db.tasks.get(1L).retry();
        registry.heartbeat(key,token,1);
        var resumed = master.pull(key,token,1).orElseThrow();
        assertThat(resumed.fields().get("resumeId")).isEqualTo(mid.id());
        exchange(master,key,token,resumed,List.of("ACCEPT","PROGRESS","PROGRESS","SUBMIT"),false);
        try (var entries=Files.list(root.resolve("vault"))) {
            assertThat(entries.count()).isEqualTo(2);
        }
        var ticket = master.checkpoints().ticket(2).orElseThrow();
        assertThat(db.attempts.get(2L).state()).isEqualTo("VERIFYING");
        var result=master.checkpoints().verify(ticket,target -> {
            var doc = vault.directory(target.file());
            assertThat(doc.resolve("reviewed.jsonl")).hasSameBinaryContentAs(
                    vault.directory(mid.file()).resolve("expanded.jsonl"));
            return vault.verify(target);
        });
        assertThat(result.outcome()).isEqualTo(Outcome.ADOPTED);
        assertThat(db.tasks.get(1L).status()).isEqualTo("DONE");
    }

    private void exchange(PrimaryDispatcher master,UUID key,byte[] token,PrimaryMessage assignment,
                          List<String> expected,boolean stop) throws Exception {
        var worker = python("worker.py",root.toString(),"1","--checkpoints");
        try (var out = worker.outputWriter(StandardCharsets.UTF_8);
             var in = worker.inputReader(StandardCharsets.UTF_8)) {
            out.write(new String(assignment.encode(),StandardCharsets.UTF_8)+"\n");
            out.flush();
            for (String kind : expected) {
                var line = in.readLine();
                assertThat(line).isNotNull();
                var msg = PrimaryMessage.decode(line.getBytes(StandardCharsets.UTF_8));
                assertThat(msg.kind().name()).isEqualTo(kind);
                msg.requireReportFor(assignment);
                if (kind.equals("SUBMIT")) {
                    // Simulate a crash after the vault write but before the DB transaction.
                    var vault = new PrimaryArtifacts(root,root.resolve("vault"),"python",PRIMARY);
                    String hash=(String)msg.fields().get("artifactHash");
                    var db=(DispatchMemory)master.store;
                    vault.capture(msg,db.tasks.get(1L).input());
                    assertThat(db.checkpoint(2,"CP3")).isNull();
                    assertThat(root.resolve("vault").resolve(hash)).isDirectory();
                }
                var reply = master.report(key,token,msg);
                reply.requireReceiptFor(msg);
                assertThat(reply.fields().get("decision")).isEqualTo("ACCEPTED");
                if (stop && kind.equals("CHECKPOINT")) {
                    worker.destroyForcibly().waitFor();
                    return;
                }
                out.write(new String(reply.encode(),StandardCharsets.UTF_8)+"\n");
                out.flush();
            }
            assertThat(worker.waitFor(10,TimeUnit.SECONDS)).isTrue();
            assertThat(worker.exitValue()).isZero();
        } finally {
            if (worker.isAlive()) worker.destroyForcibly();
        }
    }

    @Test
    void pythonProposesJavaReviewsAndRealPythonRegressionGuardsRelease() throws Exception {
        setup("""
                from test_regress import interop_suite
                interop_suite(root)
                print('ok')
                """);
        var db = new RuleCatalogTest.Memory();
        var suite = root.resolve("suite.json");
        var runner = new PythonRegression("python",PRIMARY,root);
        Files.copy(root.resolve("suite0"),suite);
        var first = new RuleCatalog(db,root,Set.of("review"),Set.of("publish"),
                RuleCatalog.hash(Files.readAllBytes(suite)),runner);
        long baseline = first.release("publish",0,List.of());
        var proposal = Files.readAllBytes(root.resolve("proposal.json"));
        long id = first.collect(7,RuleCatalogTest.artifact(proposal),proposal);
        first.review("review",id,RuleCatalog.Decision.APPROVED);
        assertThatThrownBy(() -> first.release("publish",baseline,List.of(id))).hasMessage("REGRESSION_FAILED");
        Files.copy(root.resolve("suite1"),suite,StandardCopyOption.REPLACE_EXISTING);
        var next = new RuleCatalog(db,root,Set.of("review"),Set.of("publish"),
                RuleCatalog.hash(Files.readAllBytes(suite)),runner);
        assertThat(next.release("publish",baseline,List.of(id))).isEqualTo(2L);
    }
}
