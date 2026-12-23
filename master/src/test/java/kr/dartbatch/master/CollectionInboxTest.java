package kr.dartbatch.master;

import java.io.IOException;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import static org.assertj.core.api.Assertions.*;

class CollectionInboxTest {
    @TempDir Path root;

    @Test void immutableBindingCanBeReplayedButNotSubstituted() throws Exception {
        Path storage = root.toRealPath();
        Path bindings = Files.createDirectory(storage.resolve("bindings"));
        String corp = "00000001", receipt = "20260101000001", title = "사업보고서 (2025.12)";
        String run = UUID.randomUUID().toString();
        String prefix = "watch/" + corp + "/";
        String scope = prefix+"2026-01-01/"+run+".json";
        byte[] zip = {1,2,3}, rules = {4,5};
        String content = "e".repeat(64), hash = RuleCatalog.hash(zip);
        String ref = prefix + hash + ".zip";
        var row = new CollectionInbox.Row(12,corp,receipt,LocalDate.parse("2026-01-01"),title,"A001",
                hash,content,7,ref,scope,99,RuleCatalog.hash(rules));
        var notice = Map.of("title",title,"corp",corp,"receipt",receipt,"date","2026-01-01");
        var item = Map.of("state","ACQUIRED","archiveHash",hash,"contentHash",content,"notice",notice);
        var batch = Map.of("request",Map.of("source","opendart"),"issuer",Map.of("stock","0017J0","name","법인"),
                "state","COMPLETE","items",Map.of(receipt,item));
        Files.createDirectories(storage.resolve(scope).getParent());
        Files.write(storage.resolve(ref),zip);
        Files.write(storage.resolve(scope),new JsonMapper().writeValueAsBytes(Map.of("batches", Map.of(run,batch))));
        var input = CollectionInbox.bind(storage,bindings,row,rules,"qwen4","b".repeat(64));
        assertThat(input.version()).isEqualTo(12);
        assertThat(input.rights()).isEqualTo(7);
        assertThat(input.release()).isEqualTo(99);
        assertThat(CollectionInbox.bind(storage,bindings,row,rules,"qwen4","b".repeat(64))).isEqualTo(input);
        Path dir = bindings.resolve(input.manifest().toString());
        var manifest = new JsonMapper().readTree(Files.readAllBytes(dir.resolve("manifest.json")));
        assertThat(manifest.at("/metadata/period").asString()).isEqualTo("2025.12");
        assertThat(manifest.at("/metadata/stock_code").asString()).isEqualTo("0017J0");
        Files.write(storage.resolve(ref),rules);
        assertThatThrownBy(() -> CollectionInbox.bind(storage,bindings,row,rules,"qwen4","b".repeat(64)))
                .isInstanceOf(IOException.class);
        Files.write(storage.resolve(ref),zip);
        Files.writeString(dir.resolve("manifest.json"),"corrupt");
        assertThatThrownBy(() -> CollectionInbox.bind(storage,bindings,row,rules,"qwen4","b".repeat(64)))
                .isInstanceOf(IOException.class);
    }
}
