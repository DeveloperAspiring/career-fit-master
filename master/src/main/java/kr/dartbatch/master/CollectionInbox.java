package kr.dartbatch.master;

import java.io.IOException;
import java.nio.file.*;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;
import static kr.dartbatch.master.NetworkFiles.check;

/** Poll committed collector rows. No cursor is authoritative: missing CP0s are rediscovered on restart. */
final class CollectionInbox {
    private static final JsonMapper JSON = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
    private static final Pattern PERIOD = Pattern.compile("(사업|반기|분기)보고서\\(([0-9]{4}\\.(?:0[1-9]|1[0-2]))\\)");
    private final JdbcTemplate db;
    private final PrimaryDispatcher dispatcher;
    private final Path storage, bindings;
    private final String model, weights;
    private final byte[] rules;
    private long cursor;
    private boolean missingRelease;
    private final Map<Long, Long> retryAfter = new HashMap<>();

    CollectionInbox(JdbcTemplate db, PrimaryDispatcher dispatcher, Path root, Map<String,String> env) throws IOException {
        this.db = db;
        this.dispatcher = dispatcher;
        storage = Path.of(env.get("DART_WATCH_STORAGE")).toRealPath();
        bindings = root.resolve("bindings");
        check(bindings.toRealPath().equals(bindings) && Files.isDirectory(storage));
        model = env.get("DART_PRIMARY_MODEL");
        weights = env.get("DART_PRIMARY_WEIGHTS");
        check(model != null && model.matches("[a-zA-Z0-9._-]{1,128}") && weights != null && weights.matches("[0-9a-f]{64}"));
        rules = env.containsKey("DART_PRIMARY_RULES")
                ? read(Path.of(env.get("DART_PRIMARY_RULES")).toRealPath(), 1048576)
                : "{\"rules\":{}}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        check(JSON.readTree(rules).path("rules").isObject());
        System.out.println("WATCH PRIMARY_BUNDLE " + RuleCatalog.hash(rules));
    }

    record Row(long version, String corp, String receipt, LocalDate date, String title, String kind,
               String archive, String content, long rights, String ref, String scope, long release, String bundle) {}

    void scan() {
        String bundle = RuleCatalog.hash(rules);
        boolean active = Boolean.TRUE.equals(db.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM dart_rule_release
                    WHERE stage='PRIMARY' AND status='ACTIVE' AND bundle_hash=UNHEX(?))
                """,Boolean.class,bundle));
        if (!active) {
            if (!missingRelease) System.err.println("WATCH PRIMARY_RELEASE_REQUIRED bundle=" + bundle);
            missingRelease = true;
            return;
        }
        missingRelease = false;
        long now = System.nanoTime();
        retryAfter.values().removeIf(t -> now-t >= 0);
        var rows = db.query("""
                SELECT v.id, r.corp_code, r.receipt_no, r.release_date, r.report_name, r.kind,
                  LOWER(HEX(v.archive_hash)), LOWER(HEX(v.content_hash)), v.rights_version, v.original_ref,
                  b.scope_ref, a.id, LOWER(HEX(a.bundle_hash))
                FROM dart_document_version v
                JOIN dart_report r ON r.id=v.report_id AND r.corp_code=v.corp_code AND r.current_version_id=v.id
                JOIN dart_collection_item i ON i.version_id=v.id AND i.corp_code=v.corp_code
                  AND i.receipt_no=r.receipt_no AND i.archive_hash=v.archive_hash AND i.state='ACQUIRED'
                JOIN dart_collection_batch b ON b.id=i.batch_id AND b.state='COMPLETE'
                JOIN dart_rule_release a ON a.stage='PRIMARY' AND a.status='ACTIVE' AND a.bundle_hash=UNHEX(?)
                WHERE v.id>? AND r.state='VALID' AND r.change_type='ORIGINAL' AND r.kind IN ('A001','A002','A003')
                  AND b.scope_ref LIKE 'watch/%' AND v.rights_state='ALLOWED'
                  AND v.rights_checked_at<=UTC_TIMESTAMP(6) AND (v.rights_until IS NULL OR v.rights_until>UTC_TIMESTAMP(6))
                  AND JSON_EXTRACT(v.rights_scope,'$.PRIMARY')=CAST('true' AS JSON)
                  AND NOT EXISTS(SELECT 1 FROM dart_refinement_task t WHERE t.version_id=v.id AND t.stage='PRIMARY')
                ORDER BY v.id LIMIT 20
                """, (rs,n) -> new Row(rs.getLong(1),rs.getString(2),rs.getString(3),rs.getObject(4,LocalDate.class),
                rs.getString(5),rs.getString(6),rs.getString(7),rs.getString(8),rs.getLong(9),rs.getString(10),
                rs.getString(11),rs.getLong(12),rs.getString(13)),bundle,cursor);
        for (Row row : rows) {
            cursor = row.version();
            if (retryAfter.containsKey(cursor)) continue;
            try {
                var input = bind(storage,bindings,row,rules,model,weights);
                long task = dispatcher.prepare(input); // locks and rechecks the current version, rights and release
                System.out.printf("WATCH PRIMARY READY task=%d version=%d receipt=%s%n",task,row.version(),row.receipt());
            } catch (Exception failure) {
                retryAfter.put(cursor, System.nanoTime() + java.util.concurrent.TimeUnit.MINUTES.toNanos(1));
                System.err.printf("WATCH BLOCKED version=%d receipt=%s retry=60 error=%s%n",
                        row.version(),row.receipt(),failure.getClass().getSimpleName());
            }
        }
        if (rows.size() < 20) cursor = 0;
    }

    private static byte[] read(Path path, int limit) throws IOException {
        check(path.toRealPath().equals(path) && Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS)
                && Files.size(path) <= limit);
        try (var in = Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS)) {
            byte[] data = in.readNBytes(limit+1);
            check(data.length > 0 && data.length <= limit);
            return data;
        }
    }

    static PrimaryDispatcher.Input bind(Path storage, Path bindings, Row row, byte[] rules, String model, String weights)
            throws IOException {
        String prefix = "watch/" + row.corp() + "/";
        check(row.corp().matches("[0-9]{8}") && row.archive().matches("[0-9a-f]{64}")
                && row.ref().equals(prefix + row.archive() + ".zip") && RuleCatalog.hash(rules).equals(row.bundle()));
        check(row.scope().matches(prefix + "[0-9]{4}-[0-9]{2}-[0-9]{2}/[0-9a-f-]{36}\\.json"));
        String run = Path.of(row.scope()).getFileName().toString().substring(0,36);
        var batch = JSON.readTree(read(storage.resolve(row.scope()),16*1024*1024)).path("batches").path(run);
        var item = batch.path("items").path(row.receipt());
        var notice = item.path("notice");
        String stock = batch.path("issuer").path("stock").asString("");
        String name = batch.path("issuer").path("name").asString("");
        check(stock.matches("[0-9A-Z]{6}") && !name.isBlank() && name.length() <= 512
                && batch.path("request").path("source").asString("").equals("opendart")
                && batch.path("state").asString("").equals("COMPLETE") && item.path("state").asString("").equals("ACQUIRED")
                && item.path("archiveHash").asString("").equals(row.archive())
                && item.path("contentHash").asString("").equals(row.content())
                && notice.path("corp").asString("").equals(row.corp()) && notice.path("receipt").asString("").equals(row.receipt())
                && notice.path("date").asString("").equals(row.date().toString())
                && notice.path("title").asString("").equals(row.title()));
        var match = PERIOD.matcher(row.title().replaceAll("\\s+",""));
        check(match.matches() && row.kind().equals(Map.of("사업","A001","반기","A002","분기","A003").get(match.group(1))));
        byte[] zip = read(storage.resolve(row.ref()),64*1024*1024);
        check(RuleCatalog.hash(zip).equals(row.archive()));
        var meta = new TreeMap<>(Map.of("corp_code",row.corp(),"corp_name",name,"stock_code",stock,
                "rcept_no",row.receipt(),"rcept_dt",row.date().format(DateTimeFormatter.BASIC_ISO_DATE),
                "period",match.group(2),"report_nm",row.title(),"kind",row.kind(),
                "archive_hash",row.archive(),"content_hash",row.content()));
        var doc = new TreeMap<String,Object>();
        doc.put("metadata",meta);
        doc.put("parser","toc-utf8-v1");
        doc.put("format","primary-v1");
        doc.put("version",row.version());
        doc.put("rights",row.rights());
        doc.put("release",row.release());
        doc.put("policy","watch-v1");
        doc.put("prior",null);
        doc.put("first",null);
        doc.put("model",model);
        doc.put("weights",weights);
        doc.put("bundle",row.bundle());
        byte[] manifest = JSON.writeValueAsBytes(doc);
        String hash = RuleCatalog.hash(manifest);
        UUID id = UUID.fromString(hash.substring(0,8)+"-"+hash.substring(8,12)+"-"+hash.substring(12,16)
                +"-"+hash.substring(16,20)+"-"+hash.substring(20,32));
        Path dir = bindings.resolve(id.toString());
        var files = Map.of("manifest.json",manifest,"rules.json",rules,"source.zip",zip);
        if (Files.notExists(dir,LinkOption.NOFOLLOW_LINKS)) {
            Path tmp = Files.createTempDirectory(bindings,".incoming-");
            try {
                for (var file : files.entrySet()) {
                    var path = tmp.resolve(file.getKey());
                    try (var channel = java.nio.channels.FileChannel.open(path,
                            StandardOpenOption.CREATE_NEW,StandardOpenOption.WRITE)) {
                        var data = java.nio.ByteBuffer.wrap(file.getValue());
                        while (data.hasRemaining()) channel.write(data);
                        channel.force(true);
                    }
                }
                Files.move(tmp,dir,StandardCopyOption.ATOMIC_MOVE);
            } finally {
                if (Files.exists(tmp)) {
                    for (String key : files.keySet()) Files.deleteIfExists(tmp.resolve(key));
                    Files.deleteIfExists(tmp);
                }
            }
        } else {
            for (var file : files.entrySet())
                check(Arrays.equals(file.getValue(),read(dir.resolve(file.getKey()),file.getValue().length)));
        }
        return new PrimaryDispatcher.Input(row.corp(),row.version(),row.content(),row.rights(),row.release(),
                row.bundle(),"watch-v1",id,hash,3);
    }
}
