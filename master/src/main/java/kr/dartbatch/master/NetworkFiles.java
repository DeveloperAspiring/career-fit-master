package kr.dartbatch.master;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import kr.dartbatch.common.PrimaryMessage;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import static kr.dartbatch.master.DispatchWire.id;

/** Files are scoped to one DB assignment. No archive extraction or client-specified destination. */
final class NetworkFiles {
    private static final JsonMapper JSON=new JsonMapper();
    private static final Set<String> OUTPUT=Set.of("artifact.json","clean.jsonl","expanded.jsonl",
            "index.json","parts.json","structure.json","reviewed.jsonl","reviewed-index.json",
            "changes.json","candidates.jsonl","model.jsonl","decisions.jsonl","context.jsonl",
            "validation.json","proposal.json");
    private static final int MAX_FILE=256*1024*1024;
    private static final long MAX_TOTAL=512L*1024*1024;
    private final Path root;
    private final boolean secondary;

    NetworkFiles(Path root,boolean secondary) {
        this.root=root;
        this.secondary=secondary;
    }

    static void check(boolean ok) throws IOException {
        if(!ok) throw new IOException("INVALID_TRANSFER");
    }

    private void add(Map<String,Path> entries,String remote,Path src) throws IOException {
        check(src.toRealPath().equals(src) && src.startsWith(root) && Files.isRegularFile(src));
        check(entries.put(remote,src)==null);
    }

    Map<String,Path> inputs(PrimaryMessage job) throws IOException {
        var files=new TreeMap<String,Path>();
        String manifest=UUID.fromString((String)job.fields().get("manifestId")).toString();
        if(!secondary) {
            String dir="bindings/"+manifest+"/";
            for(String name:List.of("manifest.json","rules.json","source.zip","prior.json","first.json")) {
                Path path=root.resolve(dir+name);
                if(name.equals("prior.json") || name.equals("first.json")) {
                    var header=JSON.readTree(Files.readAllBytes(root.resolve(dir+"manifest.json")));
                    if(header.path(name.split("[.]")[0]).isNull()) continue;
                }
                add(files,dir+name,path);
            }
            if(job.fields().containsKey("resumeId")) {
                String dir2="resumes/"+id(job,"workerId")+"/"+id(job,"attemptId")+"/";
                for(String name:List.of("artifact.json","resume.json","clean.jsonl","expanded.jsonl",
                        "index.json","parts.json","structure.json"))
                    add(files,dir2+name,root.resolve(dir2+name));
            }
        } else {
            Path base=root.resolve("secondary");
            Path assignment=base.resolve("assignments/"+id(job,"attemptId")+".json");
            add(files,"bindings/"+manifest+".json",assignment);
            var node=JSON.readTree(Files.readAllBytes(assignment));
            String ref=node.path("input_manifest_ref").asString("");
            check(ref.matches("inputs/[0-9a-f]{64}/[0-9a-f]{64}[.]json")
                    && ref.endsWith("/"+job.fields().get("inputHash")+".json"));
            String dir=ref.substring(0,ref.lastIndexOf('/')+1);
            add(files,ref,base.resolve(ref));
            for(String name:List.of("source.xml","artifact.json","current.json","reviewed.jsonl",
                    "reviewed-index.json","parts.json","blocks.jsonl"))
                add(files,dir+name,base.resolve(dir+name));
            if(job.fields().containsKey("resumeId")) {
                String cp=node.path("resume").path("artifact_ref").asString("");
                check(cp.matches("vault/[a-f0-9]{64}"));
                add(files,cp,base.resolve(cp));
            }
        }
        return files;
    }

    static void send(DataOutputStream out,Map<String,Path> files) throws IOException {
        long total=0;
        for(Path file:files.values()) {
            long size=Files.size(file);
            check(size<=MAX_FILE && (total+=size)<=MAX_TOTAL);
            out.writeInt((int)size);
            try(var src=Files.newInputStream(file,LinkOption.NOFOLLOW_LINKS)) {
                check(src.transferTo(out)==size);
            }
        }
        out.flush();
    }

    void receive(DataInputStream in,PrimaryMessage msg,JsonNode names) throws IOException {
        boolean publishes=msg.kind()==PrimaryMessage.Kind.CHECKPOINT || msg.kind()==PrimaryMessage.Kind.SUBMIT;
        check(names.isArray() && (publishes ? names.size()>0 : names.isEmpty()));
        if(!publishes) return;
        String artifact=UUID.fromString((String)msg.fields().get("artifactId")).toString();
        long attempt=id(msg,"attemptId");
        Path parent=secondary ? root.resolve("secondary/work/"+attempt+"/artifacts")
                :root.resolve("attempts/"+id(msg,"workerId")+"/"+attempt+"/artifacts");
        Files.createDirectories(parent);
        check(parent.toRealPath().equals(parent));
        Path staging=Files.createTempDirectory(parent,".upload-");
        try {
            long total=0;
            check(names.size()<=(secondary?1:OUTPUT.size()));
            for(var entry:names) {
                String name=entry.asString("");
                check(secondary?name.equals("result.json"):OUTPUT.contains(name));
                int size=in.readInt();
                check(size>=0 && size<=(secondary?64*1024*1024:MAX_FILE) && (total+=size)<=MAX_TOTAL);
                try(var dst=Files.newOutputStream(staging.resolve(name),StandardOpenOption.CREATE_NEW)) {
                    byte[] buffer=new byte[65536];
                    while(size>0) {
                        int n=Math.min(size,buffer.length);
                        in.readFully(buffer,0,n);
                        dst.write(buffer,0,n);
                        size-=n;
                    }
                }
            }
            Path source=secondary?staging.resolve("result.json"):staging.resolve("artifact.json");
            check(Files.size(source)<=(secondary?64*1024*1024:65536));
            check(RuleCatalog.hash(Files.readAllBytes(source)).equals(msg.fields().get("artifactHash")));
            Path target=parent.resolve(secondary?artifact+".json":artifact);
            Files.move(secondary?source:staging,target);
        } finally {
            if(Files.exists(staging)) {
                try(var files=Files.list(staging)) {
                    for(Path file:files.toList()) Files.delete(file);
                }
                Files.delete(staging);
            }
        }
    }
}
