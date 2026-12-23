package kr.dartbatch.master;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.KeyStore;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import javax.net.ssl.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import kr.dartbatch.common.PrimaryMessage;
import kr.dartbatch.common.PrimaryMessage.Stage;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.*;
import tools.jackson.databind.json.JsonMapper;
import static kr.dartbatch.master.NetworkFiles.check;

/** One master process per DB and artifact root. Only authenticated outgoing worker links. */
final class NetworkMaster {
    private static final JsonMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
    private final Path root;
    private final WorkerAuth auth;
    private final Map<UUID,Stage> stages=new HashMap<>();
    private final Set<UUID> online=ConcurrentHashMap.newKeySet();
    private final PrimaryDispatcher primary;
    private final WorkerRegistry nodes;
    private final PrimaryArtifacts artifacts;
    private final Recovery recovery;
    private final SecondaryMaster secondary;
    private final Map<String,String> profile=new TreeMap<>();
    private final JdbcTemplate sql;
    private final ScheduledExecutorService timer=Executors.newScheduledThreadPool(6);
    private final Semaphore slots=new Semaphore(64);
    private final CollectionInbox inbox;
    private long cursor;

    private static String env(String name) {
        return Objects.requireNonNull(System.getenv(name),name);
    }

    private NetworkMaster(Path config,JsonNode settings) throws Exception {
        root=Path.of(env("DART_ROOT")).toRealPath();
        for(String dir:List.of("bindings","queue","queued","vault")) Files.createDirectories(root.resolve(dir));
        String db=env("DART_DB_NAME");
        int port=Integer.parseInt(env("DART_DB_PORT"));
        check(db.matches("[A-Za-z0-9_]{1,64}") && port>0 && port<=65535);
        var data=new DriverManagerDataSource("jdbc:mysql://127.0.0.1:"+port+"/"+db+
                "?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&connectTimeout=5000&socketTimeout=30000",
                env("DART_DB_USER"),env("DART_DB_PASSWORD"));
        sql=new JdbcTemplate(data);
        sql.queryForObject("SELECT COUNT(*) FROM dart_rule_release",Long.class);
        Map<UUID,String> credentials=new HashMap<>();
        for(var client:settings.path("workers")) {
            UUID key=UUID.fromString(client.get("key").asString());
            check(stages.put(key,Stage.valueOf(client.get("stage").asString()))==null);
            credentials.put(key,client.get("digest").asString());
        }
        check(!credentials.isEmpty());
        auth=new WorkerAuth(credentials);
        var ttl=Duration.ofSeconds(90);
        var grace=Duration.ofHours(24);
        var timing=new PrimaryDispatcher.Timing(Duration.ofMinutes(5),Duration.ofMinutes(45),
                Duration.ofMinutes(40),Duration.ofHours(3),Duration.ofSeconds(2),Duration.ofMinutes(2));
        var policy=new Checkpoints.Policy("network-v1",Duration.ofMinutes(5),Duration.ofSeconds(3),3);
        var python=Path.of(env("DART_PYTHON"));
        nodes=new WorkerRegistry(data,auth,ttl,grace);
        artifacts=new PrimaryArtifacts(root,root.resolve("vault"),python.toString(),Path.of("slave/primary"));
        primary=new PrimaryDispatcher(data,auth,timing,new Checkpoints.Config(policy,artifacts));
        inbox=System.getenv("DART_WATCH_STORAGE")==null ? null : new CollectionInbox(sql,primary,root,System.getenv());
        recovery=new Recovery(primary,Set.of());
        secondary=new SecondaryMaster(data,auth,timing,policy,new SecondaryMaster.Runtime(root,python,
                Path.of("scripts/secondary_host.py"),Path.of("slave/secondary/src")),ttl,grace);
        JSON.readTree(Files.readAllBytes(config.resolve("profile.json"))).properties()
                .forEach(e->profile.put(e.getKey(),e.getValue().asString()));
        System.out.println("SECONDARY_PROFILE "+SecondaryMaster.profileHash(profile));
    }

    private void enqueue() throws IOException {
        try(var markers=Files.newDirectoryStream(root.resolve("queue"),"*.ready")) {
            for(Path marker:markers) {
                try {
                    UUID id=UUID.fromString(marker.getFileName().toString().replace(".ready",""));
                    Path dir=root.resolve("bindings/"+id);
                    check(dir.toRealPath().equals(dir));
                    Path file=dir.resolve("manifest.json");
                    check(Files.isRegularFile(file,LinkOption.NOFOLLOW_LINKS) && Files.size(file)<=1048576);
                    byte[] bytes=Files.readAllBytes(file);
                    var m=JSON.readTree(bytes);
                    var meta=m.get("metadata");
                    var input=new PrimaryDispatcher.Input(meta.get("corp_code").asString(),m.get("version").asLong(),
                            meta.get("content_hash").asString(),m.get("rights").asLong(),m.get("release").asLong(),
                            m.get("bundle").asString(),m.get("policy").asString(),id,RuleCatalog.hash(bytes),3);
                    long task=primary.prepare(input);
                    Files.move(marker,root.resolve("queued").resolve(marker.getFileName()),StandardCopyOption.REPLACE_EXISTING);
                    System.out.println("PRIMARY READY "+task);
                } catch(Exception failure) {
                    System.err.println("QUEUE_BLOCKED "+failure.getClass().getSimpleName());
                }
            }
        }
    }

    private void promote() {
        var pending=secondary.pendingParents(cursor,20);
        if(pending.isEmpty()) { cursor=0; return; }
        var available=sql.queryForList("""
                SELECT id FROM dart_rule_release WHERE stage='SECONDARY' AND status='ACTIVE'
                  AND bundle_hash=UNHEX(?) ORDER BY id DESC LIMIT 1
                """,Long.class,SecondaryMaster.profileHash(profile));
        if(available.isEmpty()) { System.err.println("SECONDARY_RELEASE_REQUIRED"); return; }
        for(long parent:pending) {
            cursor=parent;
            long task=secondary.prepare(parent,available.getFirst(),"network-v1",profile,3);
            System.out.println("SECONDARY READY "+task);
        }
    }

    private void every(String name,int seconds,Runnable work) {
        timer.scheduleWithFixedDelay(()->{
            try { work.run(); }
            catch(Exception error) { System.err.println(name+" RETRY "+error.getClass().getSimpleName()); }
        },0,seconds,TimeUnit.SECONDS);
    }

    private static void decisions(String stage,List<Checkpoints.Decision> decisions) {
        for(var decision:decisions)
            System.out.println(stage+" CP4 "+decision.outcome()+" result="+decision.resultId());
    }

    private void background() {
        every("RECOVERY",5,()->{ nodes.scan(100); recovery.sweep(100); secondary.sweep(100,"network"); });
        every("VERIFY_PRIMARY",2,()->decisions("PRIMARY",recovery.verifyOpen(10,artifacts::verify)));
        every("VERIFY_SECONDARY",2,()->decisions("SECONDARY",secondary.verifyOpen(10)));
        every("QUEUE",3,()->{ try { enqueue(); } catch(IOException e) { throw new UncheckedIOException(e); } });
        if(inbox!=null) every("WATCH",5,inbox::scan);
        every("PROJECTION",3,this::promote);
    }

    private static JsonNode read(DataInputStream in) throws IOException {
        int n=in.readInt();
        check(n>0 && n<=16384);
        byte[] raw=new byte[n];
        in.readFully(raw);
        var header=JSON.readTree(raw);
        check(header.isObject());
        return header;
    }

    private static void send(DataOutputStream out,Map<String,?> header) throws IOException {
        byte[] raw=JSON.writeValueAsBytes(header);
        check(raw.length<=16384);
        out.writeInt(raw.length);
        out.write(raw);
        out.flush();
    }

    private static String wire(PrimaryMessage message) {
        return new String(message.encode(),StandardCharsets.UTF_8);
    }

    private void connection(SSLSocket socket) throws IOException {
        socket.setSoTimeout(12000);
        socket.setTcpNoDelay(true);
        socket.startHandshake();
        var in=new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        var out=new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
        var hello=read(in);
        UUID key=UUID.fromString(hello.get("key").asString());
        byte[] token=HexFormat.of().parseHex(hello.get("token").asString());
        Stage stage=Stage.valueOf(hello.get("stage").asString());
        auth.check(key,token);
        if(!"DART/1".equals(hello.path("protocol").asString("")) || stages.get(key)!=stage
                || !online.add(key)) throw WorkerAuth.denied();
        boolean second=stage==Stage.SECONDARY;
        var registry=second?secondary.workers():nodes;
        var dispatcher=second?secondary.networkDispatcher():primary;
        var transfer=new NetworkFiles(root,second);
        PrimaryMessage job=null;
        long worker=0;
        try {
            worker=registry.register(key,token).id();
            registry.heartbeat(key,token,worker);
            // Reconnecting clients always discard unfinished computation. A prior CP3 still verifies.
            dispatcher.disconnected(worker,null);
            send(out,Map.of("type","READY","workerId",worker));
            socket.setSoTimeout(60000);
            System.out.println(stage+" ONLINE "+worker);
            long lastBeat=System.nanoTime();
            while(true) {
                var request=read(in);
                String op=request.get("type").asString();
                if(System.nanoTime()-lastBeat>=TimeUnit.SECONDS.toNanos(10)) {
                    check(registry.heartbeat(key,token,worker).availability()==WorkerRegistry.Availability.AVAILABLE);
                    lastBeat=System.nanoTime();
                }
                if(op.equals("PULL")) {
                    check(job==null);
                    job=(second?secondary.pull(key,token,worker):primary.pull(key,token,worker)).orElse(null);
                    if(job==null) { send(out,Map.of("type","IDLE")); continue; }
                    var files=transfer.inputs(job);
                    check(dispatcher.stillOwned(job));
                    var deadline=timer.schedule(()->close(socket),240,TimeUnit.SECONDS);
                    try {
                        send(out,Map.of("type","ASSIGN","wire",wire(job),"files",files.keySet()));
                        NetworkFiles.send(out,files);
                    } finally { deadline.cancel(false); }
                    System.out.println(stage+" ASSIGN "+job.fields().get("attemptId"));
                } else if(op.equals("PING")) {
                    check(job!=null && dispatcher.stillOwned(job));
                    send(out,Map.of("type","OK"));
                } else {
                    check(op.equals("REPORT") && job!=null);
                    var report=PrimaryMessage.decode(request.get("wire").asString().getBytes(StandardCharsets.UTF_8),stage);
                    report.requireReportFor(job);
                    check(dispatcher.stillOwned(job));
                    var deadline=timer.schedule(()->close(socket),240,TimeUnit.SECONDS);
                    try { transfer.receive(in,report,request.path("files")); }
                    finally { deadline.cancel(false); }
                    registry.heartbeat(key,token,worker);
                    var receipt=dispatcher.report(key,token,report);
                    boolean accepted="ACCEPTED".equals(receipt.fields().get("decision"));
                    System.out.println(stage+" "+report.kind()+" "+receipt.fields().get("decision")
                            +(report.kind()==PrimaryMessage.Kind.ERROR
                            ? " task="+report.fields().get("taskId")+" attempt="+report.fields().get("attemptId")
                                +" epoch="+report.fields().get("leaseEpoch")+" reason="+PrimaryDispatcher.errorReason(report)
                            : ""));
                    if(accepted && (report.kind()==PrimaryMessage.Kind.SUBMIT || report.kind()==PrimaryMessage.Kind.ERROR))
                        job=null;
                    send(out,Map.of("type","RECEIPT","wire",wire(receipt)));
                    if(!accepted) break;
                }
            }
        } finally {
            try { if(job!=null) dispatcher.disconnected(worker,job); }
            finally {
                online.remove(key);
                Arrays.fill(token,(byte)0);
                System.out.println(stage+" OFFLINE "+worker);
            }
        }
    }

    private static void close(Socket socket) {
        try { socket.close(); } catch(IOException ignored) { }
    }

    static void run(Path directory) throws Exception {
        var config=directory.toRealPath();
        var settings=JSON.readTree(Files.readAllBytes(config.resolve("server.json")));
        var keys=KeyStore.getInstance("PKCS12");
        char[] password=settings.get("password").asString().toCharArray();
        try(var stream=Files.newInputStream(config.resolve("server.p12"))) { keys.load(stream,password); }
        var km=KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        km.init(keys,password);
        var context=SSLContext.getInstance("TLSv1.3");
        context.init(km.getKeyManagers(),null,null);
        var server=new NetworkMaster(config,settings);
        try(var listener=(SSLServerSocket)context.getServerSocketFactory().createServerSocket()) {
            listener.setEnabledProtocols(new String[]{"TLSv1.3"});
            listener.bind(new InetSocketAddress(settings.get("bind").asString(),settings.get("port").asInt()));
            server.background();
            System.out.println("LISTENING "+listener.getLocalSocketAddress());
            while(true) {
                var socket=(SSLSocket)listener.accept();
                if(!server.slots.tryAcquire()) { close(socket); continue; }
                Thread.startVirtualThread(()->{
                    try(socket) { server.connection(socket); }
                    catch(Exception failure) { System.err.println("LINK_CLOSED "+failure.getClass().getSimpleName()); }
                    finally { server.slots.release(); }
                });
            }
        } finally { server.timer.shutdownNow(); }
    }
}
