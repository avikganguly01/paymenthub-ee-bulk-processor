package org.mifos.processor.bulk.file;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.mock.web.MockMultipartFile;

class FileStorageServiceImplTest {

    @ParameterizedTest
    @ValueSource(strings = { "march/b.csv", "march\\b.csv" })
    void foldersInAFileNameAreDropped(String name) throws IOException {
        String saved = new FileStorageServiceImpl().save(new MockMultipartFile("data", name, "text/csv", new byte[] { 1 }));
        try {
            assertThat(saved).endsWith("_b.csv").doesNotContain("/", "\\");
        } finally {
            Files.delete(Path.of(saved));
        }
    }
}
