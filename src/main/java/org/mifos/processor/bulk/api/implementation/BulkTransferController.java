package org.mifos.processor.bulk.api.implementation;

import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PLATFORM_TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_TYPE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PURPOSE;

import org.json.JSONObject;
import org.mifos.processor.bulk.api.definition.BulkTransfer;
import org.mifos.processor.bulk.file.FileStorageService;
import org.mifos.processor.bulk.intake.BatchIntake;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.mifos.processor.bulk.utility.Headers;
import org.mifos.processor.bulk.utility.Tenants;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

/**
 * The deprecated CSV upload ({@link BulkTransfer}). It went to its own route, which read the saved file under a name it
 * made up and failed after the caller had been answered 202, so no batch ever started (PHEE-552). It now goes through
 * the same intake as {@code POST /batchtransactions}: a file the checks refuse gets their 400, a good one starts a
 * batch and gets its 202 and polling path.
 */
@RestController
public class BulkTransferController implements BulkTransfer {

    private final Tenants tenants;
    private final FileStorageService fileStorageService;
    private final BatchIntake batchIntake;

    public BulkTransferController(Tenants tenants, FileStorageService fileStorageService, BatchIntake batchIntake) {
        this.tenants = tenants;
        this.fileStorageService = fileStorageService;
        this.batchIntake = batchIntake;
    }

    @Deprecated
    @Override
    public ResponseEntity<String> bulkTransfer(String requestId, String fileName, String correlationId, MultipartFile file, String purpose,
            String tenant) {
        if (!tenants.isConfigured(tenant)) {
            return error(HttpStatus.BAD_REQUEST, "Invalid tenant", "Missing or unknown " + HEADER_PLATFORM_TENANT_ID);
        }
        if (file == null || file.isEmpty() || file.getOriginalFilename() == null || file.getOriginalFilename().isBlank()) {
            return error(HttpStatus.BAD_REQUEST, "File not uploaded", "No CSV file was uploaded in the \"data\" part");
        }
        String clientCorrelationId = correlationId != null && !correlationId.isBlank() ? correlationId : requestId;
        String localFileName = fileStorageService.save(file);
        Headers headers = new Headers.HeaderBuilder().addHeader(HEADER_CLIENT_CORRELATION_ID, clientCorrelationId)
                .addHeader(PURPOSE, purpose).addHeader(HEADER_TYPE, "csv").addHeader(HEADER_PLATFORM_TENANT_ID, tenant)
                .addHeader(FILE_NAME, localFileName).build();
        CamelApiResponse response = batchIntake.start(headers);
        return ResponseEntity.status(response.getStatus()).contentType(MediaType.APPLICATION_JSON).body(response.getBody());
    }

    private static ResponseEntity<String> error(HttpStatus status, String information, String description) {
        JSONObject json = new JSONObject();
        json.put("errorInformation", information);
        json.put("errorDescription", description);
        json.put("errorCode", status.value());
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON).body(json.toString());
    }
}
