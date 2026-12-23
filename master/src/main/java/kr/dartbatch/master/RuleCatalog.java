package kr.dartbatch.master;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import javax.sql.DataSource;
import org.springframework.dao.DuplicateKeyException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** Only trusted master adapters supply authenticated actor IDs, regression reports and CP3 bytes. */
public final class RuleCatalog {
    public enum Decision { HELD, APPROVED, REJECTED }

    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
    private static final Set<String> ROLES = Set.of("TITLE","P","TABLE","TR","TH","TD");
    private static final Set<String> RESERVED = Set.of(("A BODY COL COLGROUP COMPANY-NAME COVER COVER-TITLE "
            + "DOCUMENT DOCUMENT-NAME EXTRACTION FORMULA-VERSION IMAGE IMG IMG-CAPTION LIBRARY PGBRK SPAN "
            + "SUMMARY TABLE-GROUP TBODY TE THEAD TU").split(" "));

    private final RuleStore store;
    private final Path objects;
    private final Set<String> reviewers;
    private final Set<String> publishers;
    private final String suite;
    private final java.util.function.Function<byte[],byte[]> regression;

    public RuleCatalog(DataSource db, Path objects, Set<String> reviewers, Set<String> publishers,
                       String suiteHash, java.util.function.Function<byte[],byte[]> regression) {
        this(new JdbcRuleStore(db),objects,reviewers,publishers,suiteHash,regression);
    }

    RuleCatalog(RuleStore store, Path objects, Set<String> reviewers, Set<String> publishers,
                String suiteHash, java.util.function.Function<byte[],byte[]> regression) {
        require(suiteHash.matches("[a-f0-9]{64}"));
        this.store = store;
        this.objects = objects;
        this.reviewers = Set.copyOf(reviewers);
        this.publishers = Set.copyOf(publishers);
        this.suite = suiteHash;
        this.regression = regression;
    }

    private static void require(boolean ok) {
        if (!ok) throw new IllegalStateException("RULE_CONFLICT");
    }

    private static void permit(Set<String> allowed, String actor) {
        if (!actor.matches("[A-Za-z0-9_.-]{1,64}") || !allowed.contains(actor))
            throw new SecurityException("RULE_DENIED");
    }

    static String hash(byte[] bytes) { return HexFormat.of().formatHex(WorkerAuth.digest(bytes)); }

    private String save(byte[] bytes) throws IOException {
        String key = hash(bytes);
        Files.createDirectories(objects);
        Path temp = Files.createTempFile(objects,"pending-",".tmp");
        try {
            Files.write(temp,bytes);
            try {
                Files.move(temp,objects.resolve(key));
            } catch (FileAlreadyExistsException duplicate) {
                require(Arrays.equals(bytes,read(key)));
            }
        } finally {
            Files.deleteIfExists(temp);
        }
        return key;
    }

    public byte[] read(String key) throws IOException {
        require(key.matches("[a-f0-9]{64}"));
        var path = objects.resolve(key);
        require(Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS) && Files.size(path) <= 4194304);
        byte[] data = Files.readAllBytes(path);
        require(hash(data).equals(key));
        return data;
    }

    private record Mapping(String schema, SortedMap<String,String> aliases) {}

    private static Mapping mapping(byte[] bytes) {
        require(bytes.length <= 16384);
        var node = JSON.readTree(bytes);
        var aliases = node.path("aliases");
        String schema = node.path("schema").asString("");
        require(node.size()==2 && node.path("schema").isString() && schema.matches("[a-f0-9]{64}")
                && aliases.isObject() && aliases.size() > 0 && aliases.size() <= 32);
        var map = new TreeMap<String,String>();
        aliases.properties().forEach(entry -> {
            String tag = entry.getKey();
            String role = entry.getValue().asString("");
            require(tag.matches("[A-Z][A-Z0-9_-]{0,63}") && !tag.startsWith("SECTION-")
                    && !RESERVED.contains(tag) && !ROLES.contains(tag) && ROLES.contains(role));
            map.put(tag,role);
        });
        require(Arrays.equals(bytes,JSON.writeValueAsBytes(new TreeMap<>(Map.of("aliases",map,"schema",schema)))));
        return new Mapping(schema,map);
    }

    public long collect(long attempt, byte[] artifact, byte[] proposal) throws IOException {
        require(attempt > 0 && artifact.length <= 65536);
        mapping(proposal);
        String digest = hash(proposal);
        require(digest.equals(JSON.readTree(artifact).path("files").path("proposal.json").asString("")));
        String evidence = hash(artifact);
        require(store.atomic(() -> store.submitted(attempt,evidence)));
        require(save(proposal).equals(digest) && save(artifact).equals(evidence));
        return store.atomic(() -> {
            require(store.submitted(attempt,evidence));
            var prior = store.find(attempt,digest);
            if (prior == null) return store.insert(attempt,digest,evidence);
            require(prior.evidence().equals(evidence));
            return prior.id();
        });
    }

    public void review(String actor, long id, Decision decision) {
        permit(reviewers,actor);
        var snapshot = store.proposal(id,false);
        store.atomic(() -> {
            if (decision == Decision.APPROVED) require(store.verified(snapshot.attempt(),snapshot.evidence()));
            var p = store.proposal(id,true);
            require(snapshot.hash().equals(p.hash()) && snapshot.attempt() == p.attempt()
                    && snapshot.evidence().equals(p.evidence()));
            if (p.status().equals(decision.name()) && actor.equals(p.reviewer())) return null;
            require(p.status().equals("PENDING") || p.status().equals("HELD"));
            store.decide(p,decision.name(),actor);
            return null;
        });
    }

    /** Full ordered snapshot. Empty builtin bundle is allowed only for bootstrap. */
    public long release(String actor, long expected, List<Long> ordered) throws IOException {
        permit(publishers,actor);
        var ids = List.copyOf(ordered);
        require(expected >= 0 && (expected == 0) == ids.isEmpty() && ids.size() <= 512
                && new HashSet<>(ids).size() == ids.size());
        var pinned = new TreeMap<Long,RuleStore.Proposal>();
        var rules = new TreeMap<String,Object>();
        for (long id : ids) {
            var p = store.proposal(id,false);
            require("APPROVED".equals(p.status()) && reviewers.contains(p.reviewer()));
            var rule = mapping(read(p.hash()));
            require(rules.putIfAbsent(rule.schema(),rule.aliases()) == null);
            pinned.put(id,p);
        }
        byte[] bundle = JSON.writeValueAsBytes(Map.of("rules",rules));
        require(bundle.length <= 4194304);
        String digest = hash(bundle);
        byte[] report = regression.apply(bundle.clone());
        require(report.length <= 65536);
        var proof = JSON.readTree(report);
        require(proof.path("passed").isBoolean() && proof.path("passed").asBoolean()
                && digest.equals(proof.path("bundle_hash").asString(""))
                && suite.equals(proof.path("suite_hash").asString(""))
                && proof.path("cases").isIntegralNumber() && proof.path("cases").asLong() > 0);
        require(save(bundle).equals(digest));
        String evidence = save(JSON.writeValueAsBytes(new TreeMap<>(Map.of("actor",actor,
                "expected",expected,"ids",ids,"regression",proof))));
        try {
            return store.atomic(() -> {
                var current = store.active();
                if (current.hash().equals(digest)) {
                    require(current.items().equals(ids));
                    return current.id();
                }
                require(current.id() == expected);
                for (var p : pinned.values()) require(store.verified(p.attempt(),p.evidence()));
                pinned.forEach((id, prior) -> require(store.proposal(id,true).equals(prior)));
                return store.replace(expected,digest,evidence,ids);
            });
        } catch (DuplicateKeyException collision) {
            return store.atomic(() -> {
                var current = store.active();
                if (current.hash().equals(digest) && current.items().equals(ids)) return current.id();
                throw collision;
            });
        }
    }
}
