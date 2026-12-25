package org.mifos.processor.bulk.intake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.mifos.processor.bulk.utility.Headers;

/**
 * PHEE-552 review: a step that failed after the file checks had set 200 left that 200 for a batch that never started.
 * The intake now answers 500 for any failure, and still turns a Zeebe ClientStatusException into the 412 path.
 */
class BatchIntakeSenderTest {

    private final BatchIntake intake = spy(new BatchIntake());

    @Test
    void theStartsStatusAndBodyAreTheAnswer() throws Exception {
        doReturn(new CamelApiResponse("{\"PollingPath\":\"/batch/Summary/b1\"}", 202)).when(intake).checkAndStart(headers);

        CamelApiResponse response = intake.start(headers);

        assertThat(response.getStatus()).isEqualTo(202);
        assertThat(response.getBody()).contains("/batch/Summary/b1");
    }

    @Test
    void aFailureAfterTheFileChecksIs500() throws Exception {
        doThrow(new IOException("unreadable file")).when(intake).checkAndStart(headers);

        CamelApiResponse response = intake.start(headers);

        assertThat(response.getStatus()).isEqualTo(500);
        assertThat(response.getBody()).contains("Batch not started");
    }

    @Test
    void noStatusAtAllIs500() throws Exception {
        doReturn(null).when(intake).checkAndStart(headers);

        assertThat(intake.start(headers).getStatus()).isEqualTo(500);
    }

    @Test
    void aZeebeClientStatusExceptionIsRethrown() throws Exception {
        doThrow(new ClientStatusException(Status.NOT_FOUND, null)).when(intake).checkAndStart(headers);

        assertThatThrownBy(() -> intake.start(headers)).isInstanceOf(ClientStatusException.class);
    }

    @Test
    void anUploadedFileThatStartsNoBatchIsDeleted(@TempDir Path dir) throws Exception {
        Path file = Files.writeString(dir.resolve("b.csv"), "id\n");
        Headers upload = new Headers.HeaderBuilder().addHeader("filename", file.toString()).build();
        doThrow(new IOException("unreadable file")).when(intake).checkAndStart(upload);

        intake.start(upload);

        assertThat(file).doesNotExist();
    }

    private final Headers headers = new Headers.HeaderBuilder().addHeader("Platform-TenantId", "greenbank").build();
}
