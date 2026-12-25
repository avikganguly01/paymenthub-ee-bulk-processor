package org.mifos.processor.bulk.api.implementation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.file.FileStorageService;
import org.mifos.processor.bulk.intake.BatchIntake;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.mifos.processor.bulk.utility.Headers;
import org.mifos.processor.bulk.utility.Tenants;
import org.mifos.processor.exceptionmapper.GlobalExceptionMapper;
import org.mockito.ArgumentCaptor;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.multipart.MultipartFile;

/**
 * PHEE-552 through Spring MVC: the path variables and the {@code data} part bind, and the intake's outcome is the
 * answer.
 */
class BulkTransferWebTest {

    private static final MockMultipartFile CSV = new MockMultipartFile("data", "batch.csv", "text/csv", "id\n0\n".getBytes());

    private BatchIntake intake;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        FileStorageService storage = mock(FileStorageService.class);
        when(storage.save(any(MultipartFile.class))).thenReturn("1234_batch.csv");
        intake = mock(BatchIntake.class);
        mvc = MockMvcBuilders.standaloneSetup(new BulkTransferController(new Tenants("greenbank"), storage, intake))
                .setControllerAdvice(new GlobalExceptionMapper()).build();
    }

    @Test
    void thePathsRequestIdAndTheDataPartReachTheIntake() throws Exception {
        when(intake.start(any())).thenReturn(new CamelApiResponse("{}", 202));

        mvc.perform(multipart("/bulk/transfer/r1/batch.csv").file(CSV).header("Platform-TenantId", "greenbank"))
                .andExpect(status().isAccepted());

        ArgumentCaptor<Headers> captor = ArgumentCaptor.forClass(Headers.class);
        verify(intake).start(captor.capture());
        assertThat(captor.getValue().getHeaders()).containsEntry("X-CorrelationID", "r1").containsEntry("filename", "1234_batch.csv");
    }

    @Test
    void aMissingDataPartIs400() throws Exception {
        mvc.perform(multipart("/bulk/transfer/r1/batch.csv").header("Platform-TenantId", "greenbank")).andExpect(status().isBadRequest());
    }

    @Test
    void anUndeployedWorkflowIs412() throws Exception {
        when(intake.start(any())).thenThrow(new ClientStatusException(Status.NOT_FOUND, null));

        mvc.perform(multipart("/bulk/transfer/r1/batch.csv").file(CSV).header("Platform-TenantId", "greenbank"))
                .andExpect(status().isPreconditionFailed());
    }
}
