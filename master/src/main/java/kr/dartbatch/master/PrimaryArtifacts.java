package kr.dartbatch.master;

import java.io.*;
import java.nio.file.*;
import java.security.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.Checkpoints.*;
import static kr.dartbatch.master.DispatchWire.id;

/** Local adapter. Supervisor protects bindings, vault and resume mounts against worker writes. */
public final class PrimaryArtifacts implements Storage {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
    private static final Set<String> STRUCTURE = Set.of("clean.jsonl","expanded.jsonl","index.json",
            "parts.json","structure.json");
    private static final Set<String> RESULT = Set.of("reviewed.jsonl","reviewed-index.json","changes.json",
            "candidates.jsonl","model.jsonl","decisions.jsonl","context.jsonl","validation.json");
    private final Path root;
    private final Path vault;
    private final Path script;
    private final String python;

    public PrimaryArtifacts(Path root, Path vault, String python, Path primary) {
        this.root = root.toAbsolutePath().normalize();
        this.vault = vault.toAbsolutePath().normalize();
        this.python = python;
        this.script = primary.resolve("checkpoint.py").toAbsolutePath().normalize();
    }

    private static void require(boolean ok) {
        if (!ok) throw new IllegalArgumentException("INVALID_ARTIFACT");
    }

    private static byte[] metadata(Path path) throws IOException {
        try (var stream = Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = stream.readNBytes(65537);
            require(bytes.length <= 65536);
            return bytes;
        }
    }

    private static String copy(Path path, Path dest) throws IOException {
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
        try (var in = new DigestInputStream(Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS),digest);
             var out = dest == null ? OutputStream.nullOutputStream()
                     : Files.newOutputStream(dest,StandardOpenOption.CREATE_NEW,StandardOpenOption.SYNC)) {
            byte[] buffer = new byte[65536];
            long total = 0;
            for (int n; (n=in.read(buffer))!=-1;) {
                total += n;
                require(total <= 256L*1024*1024);
                out.write(buffer,0,n);
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static void checkFiles(byte[] body, Artifact file, Path src, Path dest) throws IOException {
        require(RuleCatalog.hash(body).equals(file.hash()));
        var doc = JSON.readTree(body);
        require(file.format().equals(doc.path("format").asString("")));
        var names = new HashSet<>(STRUCTURE);
        var entries = doc.path("files");
        if (file.format().equals("primary-v1")) {
            names.addAll(RESULT);
            if (entries.has("proposal.json")) names.add("proposal.json");
        }
        require(entries.isObject() && entries.size()==names.size());
        for (String name : names) {
            String digest = entries.path(name).asString("");
            require(digest.matches("[a-f0-9]{64}") && digest.equals(copy(src.resolve(name),
                    dest == null ? null : dest.resolve(name))));
        }
        if (dest != null) Files.write(dest.resolve("artifact.json"),body,StandardOpenOption.CREATE_NEW,
                StandardOpenOption.SYNC);
    }

    public Review verify(Target target) {
        Verdict verdict;
        try {
            require("primary-v1".equals(target.file().format()));
            reproduce(target.input(), directory(target.file()), script.resolveSibling("verify_result.py"));
            verdict = Verdict.PASSED;
        } catch (IllegalArgumentException inconsistent) {
            verdict = Verdict.QUARANTINE;
        } catch (IOException unavailable) {
            verdict = Verdict.TEMPORARY;
        }
        var evidence = String.join(":", "replay-v1", target.input().fingerprint(), target.file().hash(),
                Long.toString(target.ticket().id()), verdict.name());
        return new Review(verdict, RuleCatalog.hash(evidence.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    private void reproduce(PrimaryDispatcher.Input input, Path folder, Path script) throws IOException {
        var command = new ProcessBuilder(python,"-E","-s","-B",script.toString(),
                root.resolve("bindings").resolve(input.manifest().toString()).toString(),
                folder.toString(),input.fingerprint()).redirectError(ProcessBuilder.Redirect.DISCARD)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD);
        command.environment().keySet().removeIf(k -> k.startsWith("PRIMARY_") || k.startsWith("STRATA_")
                || k.startsWith("TRIAL_") || k.startsWith("DART_DB_") || k.equals("DART_API_KEY") || k.equals("MYSQL_PWD"));
        var child = command.start();
        try {
            if (!child.waitFor(120,TimeUnit.SECONDS)) throw new IOException("CHECK_TIMEOUT");
            if (child.exitValue()!=0 && child.exitValue()!=2) throw new IOException("CHECK_FAILED");
            require(child.exitValue()==0);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("INTERRUPTED");
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
    }

    @Override
    public Artifact capture(PrimaryMessage msg, PrimaryDispatcher.Input input) {
        boolean middle = msg.kind()==PrimaryMessage.Kind.CHECKPOINT;
        String artifact = (String)msg.fields().get("artifactId");
        var src = root.resolve("attempts").resolve(""+id(msg,"workerId")).resolve(""+id(msg,"attemptId"))
                .resolve("artifacts").resolve(artifact);
        try {
            require(src.toRealPath().equals(src));
            byte[] bytes = metadata(src.resolve("artifact.json"));
            String digest = (String)msg.fields().get("artifactHash");
            var file = new Artifact(digest,digest,
                    middle ? "structure-v1" : "primary-v1");
            require(RuleCatalog.hash(bytes).equals(file.hash()));
            var doc = JSON.readTree(bytes);
            require(artifact.equals(doc.path("artifactId").asString(""))
                    && (middle ? "CP2" : "CP3").equals(doc.path("point").asString(""))
                    && input.fingerprint().equals(doc.path("input").asString("")));
            for (var pair : Map.of("task","taskId","attempt","attemptId","epoch","leaseEpoch").entrySet()) {
                var number = doc.path(pair.getKey());
                require(number.isIntegralNumber() && number.canConvertToLong()
                        && number.longValue()==id(msg,pair.getValue()));
            }
            Files.createDirectories(vault);
            Path committed = directory(file);
            if (Files.exists(committed)) {
                require(intact(file));
                return file;
            }
            Path folder = Files.createTempDirectory(vault,".pending-");
            try {
                checkFiles(bytes,file,src,folder);
                if (middle) reproduce(input,folder,script);
                else {
                    var status = JSON.readTree(metadata(folder.resolve("validation.json")));
                    require(status.path("complete").isBoolean() && status.path("complete").asBoolean()
                            && input.fingerprint().equals(status.path("input_hash").asString("")));
                }
                try {
                    Files.move(folder,committed);
                } catch (FileAlreadyExistsException | DirectoryNotEmptyException concurrent) {
                    require(intact(file));
                }
            } finally {
                if (Files.isDirectory(folder,LinkOption.NOFOLLOW_LINKS)) {
                    try (var entries=Files.newDirectoryStream(folder)) {
                        for (Path path:entries) Files.delete(path);
                    }
                    Files.delete(folder);
                }
            }
            return file;
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        } catch (tools.jackson.core.JacksonException ex) {
            throw new IllegalArgumentException("INVALID_ARTIFACT");
        }
    }

    public Path directory(Artifact file) {
        require(file.ref().matches("[0-9a-f]{64}") && file.ref().equals(file.hash()));
        return vault.resolve(file.ref());
    }

    @Override
    public boolean intact(Artifact file) {
        try {
            Path path = directory(file);
            checkFiles(metadata(path.resolve("artifact.json")),file,path,null);
            return true;
        } catch (IllegalArgumentException | tools.jackson.core.JacksonException invalid) {
            return false;
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    @Override
    public void provision(PrimaryMessage job, Artifact file) {
        Path target = root.resolve("resumes").resolve(""+id(job,"workerId")).resolve(""+id(job,"attemptId"));
        try {
            Files.createDirectories(target.getParent());
            byte[] descriptor = JSON.writeValueAsBytes(new TreeMap<>(Map.of("task",id(job,"taskId"),
                    "attempt",id(job,"attemptId"),"epoch",id(job,"leaseEpoch"),
                    "checkpoint",id(job,"resumeId"),"hash",file.hash())));
            if (!Files.exists(target)) {
                Path stage = Files.createTempDirectory(target.getParent(),".resume-");
                Path src = directory(file);
                checkFiles(metadata(src.resolve("artifact.json")),file,src,stage);
                Files.write(stage.resolve("resume.json"),descriptor,StandardOpenOption.CREATE_NEW);
                try {
                    Files.move(stage,target);
                } catch (FileAlreadyExistsException concurrent) {
                    // Another delivery published the same immutable assignment. Verify it below.
                }
            }
            require(Arrays.equals(metadata(target.resolve("resume.json")),descriptor));
            checkFiles(metadata(target.resolve("artifact.json")),file,target,null);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }
}
