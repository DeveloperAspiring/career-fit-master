package kr.dartbatch.master;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;
import kr.dartbatch.common.PrimaryMessage;

import static org.assertj.core.api.Assertions.*;

class NetworkFilesTest {
    @TempDir Path root;

    @Test void binaryLengthAndFileOrderAreUnambiguous() throws Exception {
        var out = new ByteArrayOutputStream();
        var files = new TreeMap<String,Path>();
        files.put("z",Files.write(root.resolve("z"),new byte[]{0,10,13}));
        files.put("a",Files.createFile(root.resolve("a")));
        NetworkFiles.send(new DataOutputStream(out),files);
        var input = new DataInputStream(new ByteArrayInputStream(out.toByteArray()));
        assertThat(input.readInt()).isZero();
        assertThat(input.readInt()).isEqualTo(3);
        assertThat(input.readAllBytes()).containsExactly(0,10,13);
    }

    @Test void refuseUnknownOutputNamesOversizeTruncationAndTamper() throws Exception {
        var json = new JsonMapper();
        var body = new TreeMap<String,Object>();
        body.put("version",1L);
        body.put("type","SUBMIT");
        body.put("stage","PRIMARY");
        body.put("workerId",1L);
        body.put("taskId",1L);
        body.put("attemptId",1L);
        body.put("leaseEpoch",1L);
        body.put("inputHash","a".repeat(64));
        body.put("messageId",UUID.randomUUID().toString());
        body.put("artifactId",UUID.randomUUID().toString());
        body.put("artifactHash","b".repeat(64));
        var message=PrimaryMessage.create(body);
        var store=new NetworkFiles(root,false);
        for(String name:List.of("../escape","artifact.json")) {
            for(int length:List.of(-1,268435457,20,1)) {
                var out=new ByteArrayOutputStream();
                new DataOutputStream(out).writeInt(length);
                out.write(0);
                var stream=new DataInputStream(new ByteArrayInputStream(out.toByteArray()));
                assertThatThrownBy(()->store.receive(stream,message,json.readTree(json.writeValueAsBytes(List.of(name)))))
                        .isInstanceOf(IOException.class);
            }
        }
        try(var entries=Files.list(root.resolve("attempts/1/1/artifacts"))) {
            assertThat(entries.count()).isZero();
        }
    }
}
