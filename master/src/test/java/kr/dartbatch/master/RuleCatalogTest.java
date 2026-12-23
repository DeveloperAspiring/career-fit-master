package kr.dartbatch.master;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import static org.assertj.core.api.Assertions.*;
import static kr.dartbatch.master.RuleCatalog.Decision.*;

class RuleCatalogTest {
    @TempDir Path root;
    final Memory db = new Memory();
    final String suite = "e".repeat(64);
    final String schema = "a".repeat(64);
    final byte[] rule = bytes("{\"aliases\":{\"HEADING\":\"TITLE\",\"PARAGRAPH\":\"P\"},\"schema\":\""+schema+"\"}");
    final byte[] artifact = artifact(rule);
    Runnable afterRun = () -> {};
    String regressionSuite = suite;

    static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }
    static byte[] artifact(byte[] proposal) {
        return bytes("{\"files\":{\"proposal.json\":\""+RuleCatalog.hash(proposal)+"\"}}");
    }

    RuleCatalog catalog() {
        return new RuleCatalog(db,root,Set.of("reviewer"),Set.of("publisher"),suite,bundle -> {
            afterRun.run();
            return new JsonMapper().writeValueAsBytes(Map.of("passed",true,"cases",2,
                    "suite_hash",regressionSuite,"bundle_hash",RuleCatalog.hash(bundle)));
        });
    }

    static class Memory implements RuleStore {
        Release head = new Release(0,"",List.of());
        final Map<Long,Proposal> proposals = new HashMap<>();
        boolean valid = true;
        boolean fail;

        public synchronized <T> T atomic(Supplier<T> action) {
            var old = head;
            try { return action.get(); }
            catch (RuntimeException e) { head = old; throw e; }
        }
        public boolean submitted(long attempt,String evidence) { return attempt == 7; }
        public boolean verified(long attempt,String evidence) { return valid && submitted(attempt,evidence); }
        public Proposal find(long attempt,String hash) {
            return proposals.values().stream().filter(p -> p.attempt()==attempt && p.hash().equals(hash))
                    .findFirst().orElse(null);
        }
        public long insert(long attempt,String hash,String evidence) {
            long id = proposals.size()+1;
            proposals.put(id,new Proposal(id,attempt,hash,evidence,"PENDING",null));
            return id;
        }
        public Proposal proposal(long id,boolean lock) { return proposals.get(id); }
        public void decide(Proposal p,String state,String actor) {
            proposals.put(p.id(),new Proposal(p.id(),p.attempt(),p.hash(),p.evidence(),state,actor));
        }
        public Release active() { return head; }
        public long replace(long expected,String hash,String proof,List<Long> ids) {
            head = new Release(expected+1,hash,ids);
            if (fail) throw new IllegalStateException("INSERT_FAILED");
            return head.id();
        }
    }

    @Test
    void evidenceIdentityAndAllowlist() throws Exception {
        var c = catalog();
        assertThatThrownBy(() -> c.collect(8,artifact,rule)).hasMessage("RULE_CONFLICT");
        assertThatThrownBy(() -> c.collect(7,bytes("{}"),rule)).hasMessage("RULE_CONFLICT");
        byte[] illegal = bytes("{\"aliases\":{\"BODY\":\"TITLE\"},\"schema\":\""+schema+"\"}");
        assertThatThrownBy(() -> c.collect(7,artifact(illegal),illegal)).hasMessage("RULE_CONFLICT");
        assertThat(c.collect(7,artifact,rule)).isOne();
        assertThat(c.collect(7,artifact,rule)).isOne();
        assertThat(db.proposals).hasSize(1);
        assertThat(db.proposals.get(1L).status()).isEqualTo("PENDING");
    }

    @Test
    void requiresReviewAndValidOriginAndProtectsFinalDecision() throws Exception {
        var c = catalog();
        long id = c.collect(7,artifact,rule);
        assertThatThrownBy(() -> c.review("publisher",id,APPROVED)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> c.release("reviewer",0,List.of())).isInstanceOf(SecurityException.class);
        c.review("reviewer",id,HELD);
        db.valid = false;
        assertThatThrownBy(() -> c.review("reviewer",id,APPROVED)).hasMessage("RULE_CONFLICT");
        assertThatThrownBy(() -> c.release("publisher",1,List.of(id))).hasMessage("RULE_CONFLICT");
        c.review("reviewer",id,REJECTED);
        db.valid = true;
        assertThatThrownBy(() -> c.review("reviewer",id,APPROVED)).hasMessage("RULE_CONFLICT");
    }

    @Test
    void releaseNeedsExactRegressionAndCannotOverwriteChangedHead() throws Exception {
        var c = catalog();
        long base = c.release("publisher",0,List.of());
        assertThat(c.read(db.head.hash())).isEqualTo(bytes("{\"rules\":{}}"));
        long id = c.collect(7,artifact,rule);
        c.review("reviewer",id,APPROVED);
        regressionSuite = "f".repeat(64);
        assertThatThrownBy(() -> c.release("publisher",base,List.of(id))).hasMessage("RULE_CONFLICT");
        regressionSuite = suite;
        afterRun = () -> db.valid = false;
        assertThatThrownBy(() -> c.release("publisher",base,List.of(id))).hasMessage("RULE_CONFLICT");
        db.valid = true;
        afterRun = () -> db.head = new RuleStore.Release(9,"other",List.of(33L));
        assertThatThrownBy(() -> c.release("publisher",base,List.of(id))).hasMessage("RULE_CONFLICT");
        assertThat(db.head.id()).isEqualTo(9);
    }

    @Test
    void rollbackAndCompetingPublishersProduceOnlyOneNewVersion() throws Exception {
        var c = catalog();
        long base = c.release("publisher",0,List.of());
        long id = c.collect(7,artifact,rule);
        c.review("reviewer",id,APPROVED);
        db.fail = true;
        assertThatThrownBy(() -> c.release("publisher",base,List.of(id))).hasMessage("INSERT_FAILED");
        assertThat(db.head.id()).isEqualTo(base);
        db.fail = false;
        try (var pool = Executors.newFixedThreadPool(4)) {
            List<Future<Long>> results = new ArrayList<>();
            for (int i=0;i<8;i++) results.add(pool.submit(() -> c.release("publisher",base,List.of(id))));
            for (var future : results) assertThat(future.get()).isEqualTo(2L);
        }
        assertThat(db.head.items()).containsExactly(id);
        assertThat(c.read(db.head.hash())).isEqualTo(bytes("{\"rules\":{\""+schema+"\":{\"HEADING\":\"TITLE\",\"PARAGRAPH\":\"P\"}}}"));
        Files.writeString(root.resolve(db.head.hash()),"changed");
        assertThatThrownBy(() -> c.read(db.head.hash())).hasMessage("RULE_CONFLICT");
    }
}
