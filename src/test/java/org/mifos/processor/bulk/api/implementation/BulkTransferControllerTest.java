package org.mifos.processor.bulk.api.implementation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.file.FileStorageService;
import org.mifos.processor.bulk.intake.BatchIntake;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.mifos.processor.bulk.utility.Headers;
import org.mifos.processor.bulk.utility.Tenants;
import org.mockito.ArgumentCaptor;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;

/**
 * PHEE-552: the deprecated {@code POST /bulk/transfer/{requestId}/{fileName}} answered 202 and never started a batch.
 * It now hands the saved file to the same intake as {@code POST /batchtransactions} and answers with its outcome.
 */
@SuppressWarnings("deprecation")
class BulkTransferControllerTest {

    private static final MockMultipartFile CSV = new MockMultipartFile("data", "batch.csv", "text/csv",
            "id,request_id,payment_mode\n0,r0,MOJALOOP\n".getBytes());

    private FileStorageService storage;
    private BatchIntake intake;
    private BulkTransferController controller;

    @BeforeEach
    void setUp() {
        storage = mock(FileStorageService.class);
        intake = mock(BatchIntake.class);
        controller = new BulkTransferController(new Tenants("greenbank, bluebank, redbank"), storage, intake);
        when(storage.save(any(org.springframework.web.multipart.MultipartFile.class))).thenReturn("1234_batch.csv");
    }

    @Test
    void aMissingOrUnknownTenantIs400AndNothingIsSaved() {
        for (String tenant : new String[] { null, "", "nobank" }) {
            ResponseEntity<String> response = controller.bulkTransfer("r1", "batch.csv", null, CSV, "p", tenant);

            assertThat(response.getStatusCode().value()).as("tenant %s", tenant).isEqualTo(400);
            assertThat(response.getBody()).contains("Platform-TenantId");
        }
        verifyNoInteractions(storage, intake);
    }

    @Test
    void noFileIs400() {
        MockMultipartFile empty = new MockMultipartFile("data", "batch.csv", "text/csv", new byte[0]);

        assertThat(controller.bulkTransfer("r1", "batch.csv", null, null, "p", "greenbank").getStatusCode().value()).isEqualTo(400);
        assertThat(controller.bulkTransfer("r1", "batch.csv", null, empty, "p", "greenbank").getStatusCode().value()).isEqualTo(400);
        verifyNoInteractions(storage, intake);
    }

    @Test
    void theSavedFileGoesToTheBatchIntakeAsCsvUnderThePathsRequestId() {
        when(intake.start(any())).thenReturn(new CamelApiResponse("{\"PollingPath\":\"/batch/Summary/b1\"}", 202));

        ResponseEntity<String> response = controller.bulkTransfer("r1", "ignored.csv", null, CSV, "salaries", "greenbank");

        assertThat(response.getStatusCode().value()).isEqualTo(202);
        assertThat(response.getBody()).contains("/batch/Summary/b1");
        Map<String, Object> headers = sentHeaders();
        assertThat(headers).containsEntry("filename", "1234_batch.csv").containsEntry("Type", "csv")
                .containsEntry("X-CorrelationID", "r1").containsEntry("purpose", "salaries").containsEntry("Platform-TenantId", "greenbank");
    }

    @Test
    void anXCorrelationIdHeaderTakesThePathsPlace() {
        when(intake.start(any())).thenReturn(new CamelApiResponse("{}", 202));

        controller.bulkTransfer("r1", "batch.csv", "corr-9", CSV, "p", "greenbank");

        assertThat(sentHeaders()).containsEntry("X-CorrelationID", "corr-9");
    }

    @Test
    void aFileTheChecksRefuseGetsTheirStatusNot202() {
        when(intake.start(any())).thenReturn(new CamelApiResponse("{\"errorInformation\":\"No valid rows\"}", 400));

        ResponseEntity<String> response = controller.bulkTransfer("r1", "batch.csv", null, CSV, "p", "greenbank");

        assertThat(response.getStatusCode().value()).isEqualTo(400);
        assertThat(response.getBody()).contains("No valid rows");
    }

    private Map<String, Object> sentHeaders() {
        ArgumentCaptor<Headers> captor = ArgumentCaptor.forClass(Headers.class);
        verify(intake).start(captor.capture());
        return captor.getValue().getHeaders();
    }
}
