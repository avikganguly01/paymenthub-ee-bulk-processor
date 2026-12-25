package org.mifos.processor.bulk.file;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockMultipartFile;

class FileStorageServiceImplTest {

    @Test
    void foldersInAFileNameAreDropped() throws IOException {
        String saved = new FileStorageServiceImpl().save(new MockMultipartFile("data", "a/../..\\x.csv", "text/csv", new byte[] { 1 }));
        try {
            assertThat(saved).endsWith("_x.csv").doesNotContain("/", "\\");
        } finally {
            Files.delete(Path.of(saved));
        }
    }
}
