package org.mifos.processor.bulk;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * PHEE-515: things removed from the main code that must not come back. A source check, because each lived in a route
 * builder that needs the whole application to start.
 */
class SecurityRegressionTest {

    private static List<String> mainSources() throws IOException {
        try (Stream<Path> files = Files.walk(Path.of("src/main/java"))) {
            return files.filter(p -> p.toString().endsWith(".java")).map(p -> {
                try {
                    return Files.readString(p);
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }).toList();
        }
    }

    @Test
    void noUnauthenticatedTestRoutes() throws IOException {
        // test/auth handed out an operations-app token to anyone
        assertThat(mainSources()).noneMatch(source -> source.contains("rest:get:test/"));
        // replayed any bucket file as GSMA/SLCB payments through Kafka
        assertThat(mainSources()).noneMatch(source -> source.contains("rest:GET:/channel/bulk/transfer"));
    }

    @Test
    void noJvmWideHostnameVerifierOverride() throws IOException {
        // the account lookup switched hostname checking off for every HTTPS call in the JVM after each lookup
        assertThat(mainSources()).noneMatch(source -> source.contains("setDefaultHostnameVerifier"));
    }
}
