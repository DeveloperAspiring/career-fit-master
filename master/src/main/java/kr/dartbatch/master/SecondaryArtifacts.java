package kr.dartbatch.master;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.master.Checkpoints.*;
import kr.dartbatch.master.PrimaryDispatcher.Input;
import tools.jackson.databind.json.JsonMapper;
import static kr.dartbatch.master.DispatchWire.id;

/** Only the supervisor may write plans, assignments and the content-addressed vault. */
final class SecondaryArtifacts implements Storage {
    private static final JsonMapper JSON=new JsonMapper();
    private static final int MAX=64*1024*1024;
    private final SecondaryMaster.Runtime runtime;
    private final Path area;
    private final JdbcDispatchStore db;

    SecondaryArtifacts(SecondaryMaster.Runtime runtime,JdbcDispatchStore db) {
        this.runtime=runtime;
        this.db=db;
        area=runtime.root().resolve("secondary");
        try {
            Files.createDirectories(area.resolve("vault"));
        } catch(IOException e) { throw new UncheckedIOException(e); }
    }

    ProcessBuilder command(String operation) {
        var process=new ProcessBuilder(runtime.python().toString(),"-E","-s","-B","-X","utf8",
                runtime.host().toString(),operation,runtime.sdk().toString(),runtime.root().toString());
        // Neither the verifier nor the worker is a database client.
        process.environment().keySet().removeIf(k->!Set.of("SYSTEMROOT","WINDIR","PATH","PATHEXT",
                "COMSPEC","USERPROFILE","HOME","APPDATA","LOCALAPPDATA","PROGRAMFILES","PROGRAMDATA",
                "TEMP","TMP","HOMEDRIVE","HOMEPATH","CUDA_PATH").contains(k.toUpperCase(Locale.ROOT)));
        return process.redirectError(ProcessBuilder.Redirect.DISCARD);
    }

    private String invoke(String operation,Map<String,?> data) {
        try {
            Process child=command(operation).start();
            try {
                try(var out=child.getOutputStream()) { out.write(JSON.writeValueAsBytes(data)); }
                if(!child.waitFor(150,TimeUnit.SECONDS)) throw new IOException("HOST_TIMEOUT");
                if(child.exitValue()==2) {
                    String code=new String(child.getInputStream().readNBytes(96),StandardCharsets.US_ASCII).strip();
                    String location=code.matches("[A-Za-z]+ [A-Za-z_]+ [0-9]+")?" "+code:"";
                    throw new IllegalArgumentException("INVALID_SECONDARY_"+operation+location);
                }
                if(child.exitValue()==3) {
                    String code=new String(child.getInputStream().readNBytes(64),StandardCharsets.US_ASCII).strip();
                    if(code.matches("[A-Za-z]+ [0-9]+")) throw new IOException(operation+" "+code);
                }
                if(child.exitValue()!=0) throw new IOException("HOST_FAILED_"+operation);
                return new String(child.getInputStream().readNBytes(128),StandardCharsets.US_ASCII).strip();
            } finally { SecondaryMaster.terminate(child); }
        } catch(InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new UncheckedIOException(new IOException("HOST_INTERRUPTED",e));
        } catch(IOException e) { throw new UncheckedIOException(e); }
    }

    Input seal(Input first,ResultAccess.Snapshot parent,long release,String policy,Map<String,String> profile,long limit) {
        var current=Map.ofEntries(Map.entry("stage","PRIMARY"),Map.entry("status","DONE"),
                Map.entry("is_current",true),Map.entry("validity","VALID"),Map.entry("corp_code",parent.corp()),
                Map.entry("receipt_no",parent.receipt()),Map.entry("version_id",""+parent.version()),
                Map.entry("input_result_id",""+parent.result()),Map.entry("input_validity_version",""+parent.validity()),
                Map.entry("input_hash",parent.inputHash()),Map.entry("artifact_hash",parent.artifactHash()));
        var hash=invoke("seal",Map.of("current",current,"release",""+release,"policy",policy,
                "binding",first.manifest().toString(),"profile",profile));
        return new Input(first.corp(),first.version(),first.content(),first.rights(),release,
                SecondaryMaster.profileHash(profile),policy,UUID.fromString(hash.substring(0,8)+"-"+hash.substring(8,12)
                +"-"+hash.substring(12,16)+"-"+hash.substring(16,20)+"-"+hash.substring(20,32)),
                hash,limit,new PrimaryDispatcher.Parent(parent.result(),parent.validity(),parent.artifactHash()));
    }

    void bind(PrimaryMessage assignment,String resume) {
        var args=new HashMap<String,Object>();
        args.put("frame",JSON.readTree(assignment.encode()));
        if(resume!=null) args.put("resume",resume);
        invoke("bind",args);
    }

    public void provision(PrimaryMessage job,Artifact file) {
        if(!intact(file)) throw new IllegalArgumentException("BAD_RESUME");
        bind(job,file.hash());
    }

    private Path path(Artifact file) {
        if(!file.hash().matches("[a-f0-9]{64}") || !file.ref().equals("vault/"+file.hash()))
            throw new IllegalArgumentException("BAD_VAULT_REF");
        return area.resolve(file.ref());
    }

    private static byte[] read(Path src) throws IOException {
        try(var input=Files.newInputStream(src,LinkOption.NOFOLLOW_LINKS)) {
            var raw=input.readNBytes(MAX+1);
            if(raw.length==0 || raw.length>MAX) throw new IllegalArgumentException("ARTIFACT_SIZE");
            return raw;
        }
    }

    public boolean intact(Artifact file) {
        try { return file.hash().equals(RuleCatalog.hash(read(path(file)))); }
        catch(IllegalArgumentException bad) { return false; }
        catch(IOException e) { throw new UncheckedIOException(e); }
    }

    public Artifact capture(PrimaryMessage msg,Input input) {
        long attempt=id(msg,"attemptId");
        String hash=(String)msg.fields().get("artifactHash");
        boolean cp2=msg.kind()==PrimaryMessage.Kind.CHECKPOINT;
        var file=new Artifact("vault/"+hash,hash,input.format(cp2));
        var src=area.resolve("work/"+attempt+"/artifacts/"+msg.fields().get("artifactId")+".json");
        try {
            if(!src.toRealPath().equals(src)) throw new IllegalArgumentException("ARTIFACT_PATH");
            byte[] raw=read(src);
            if(!RuleCatalog.hash(raw).equals(hash)) throw new IllegalArgumentException("BAD_DIGEST");
            var target=path(file);
            if(!Files.exists(target)) {
                Path tmp=Files.createTempFile(target.getParent(),".incoming-",".part");
                try {
                    Files.write(tmp,raw,StandardOpenOption.WRITE,StandardOpenOption.SYNC);
                    try { Files.move(tmp,target); }
                    catch(FileAlreadyExistsException raced) { /* Check the winning copy below. */ }
                } finally { Files.deleteIfExists(tmp); }
            }
            if(!intact(file)) throw new IllegalArgumentException("VAULT_CONFLICT");
            if(cp2) validate(id(msg,"taskId"),attempt,id(msg,"leaseEpoch"),input,file,null);
            return file;
        } catch(IOException e) { throw new UncheckedIOException(e); }
    }

    private void validate(long task,long attempt,long epoch,Input input,Artifact file,String checkpoint) {
        var args=new HashMap<String,String>();
        args.put("attempt",""+attempt);
        args.put("task",""+task);
        args.put("epoch",""+epoch);
        args.put("hash",file.hash());
        args.put("input",input.fingerprint());
        args.put("point",checkpoint==null?"CP2":"CP3");
        if(checkpoint!=null) args.put("checkpoint",checkpoint);
        invoke("validate",args);
    }

    Review verify(Target target) {
        Ticket t=target.ticket();
        var origin=db.atomic(()->{
            long resume=db.resumed(t.attempt());
            return resume==0 ? db.checkpoint(t.attempt(),"CP2") : db.lockMark(resume);
        });
        Verdict decision;
        if(origin==null || !origin.state().equals("REUSABLE") || !origin.input().equals(target.input().fingerprint())
                || origin.task()!=t.task() || !intact(origin.file())) decision=Verdict.DAMAGED;
        else {
            try {
                validate(t.task(),t.attempt(),originEpoch(t),target.input(),target.file(),origin.file().hash());
                decision=intact(origin.file())?Verdict.PASSED:Verdict.DAMAGED;
            } catch(IllegalArgumentException rejected) { decision=Verdict.QUARANTINE; }
        }
        var evidence="secondary-v1:"+t.id()+":"+target.input().fingerprint()+":"+target.file().hash()+":"+decision;
        return new Review(decision,RuleCatalog.hash(evidence.getBytes(StandardCharsets.UTF_8)));
    }

    private long originEpoch(Ticket ticket) {
        return db.atomic(()->db.lockAttempt(ticket.attempt()).epoch());
    }
}
