package kr.dartbatch.master;

import java.io.IOException;
import java.nio.file.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** Executable and corpus are fixed by the operator, never by a submitted rule. */
public final class PythonRegression implements Function<byte[],byte[]> {
    private final String python;
    private final Path script;
    private final Path suite;

    public PythonRegression(String python, Path primary, Path suite) {
        this.python = python;
        this.script = primary.resolve("regress.py");
        this.suite = suite;
    }

    @Override
    public byte[] apply(byte[] bytes) {
        try {
            Path input = Files.createTempFile("primary-rules-", ".json");
            try {
                Files.write(input,bytes);
                var builder = new ProcessBuilder(python,"-E","-s","-B",script.toString(),suite.toString())
                        .redirectInput(input.toFile()).redirectError(ProcessBuilder.Redirect.DISCARD);
                builder.environment().keySet().removeIf(k -> k.startsWith("STRATA_") || k.startsWith("PRIMARY_"));
                Process child = builder.start();
                try {
                    if (!child.waitFor(120,TimeUnit.SECONDS) || child.exitValue() != 0)
                        throw new IllegalStateException("REGRESSION_FAILED");
                    try (var stream = child.getInputStream()) {
                        return stream.readNBytes(65537);
                    }
                } finally {
                    if (child.isAlive()) child.destroyForcibly();
                }
            } finally {
                Files.deleteIfExists(input);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("REGRESSION_INTERRUPTED");
        } catch (IOException ex) {
            throw new IllegalStateException("REGRESSION_UNAVAILABLE");
        }
    }
}
