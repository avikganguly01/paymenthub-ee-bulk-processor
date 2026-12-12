package org.mifos.processor.bulk.api.definition;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PURPOSE;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.multipart.MultipartFile;

/**
 * The old CSV upload. Use {@code POST /batchtransactions}: this one takes no callback URL, programme or registering
 * institution, and is kept only for existing callers. It runs the same checks and starts the same batch.
 */
public interface BulkTransfer {

    /**
     * Starts a batch from the uploaded CSV ({@code data}, whose own file name must end in {@code .csv}). Answers 202
     * with the batch's polling path, 400 for a missing or unknown tenant, no file or a file the checks refuse, 412 when
     * the tenant's workflow isn't deployed and 500 when the batch couldn't be started. The {@code Type} and
     * {@code filename} headers are not read: the upload is always a CSV.
     *
     * @param requestId
     *            the request's ID; {@code X-CorrelationID}, when sent, takes its place
     * @param fileName
     *            kept in the path for existing callers; the uploaded file's own name is the one used
     */
    @Deprecated
    @PostMapping(value = "/bulk/transfer/{requestId}/{fileName}", produces = "application/json")
    ResponseEntity<String> bulkTransfer(@PathVariable("requestId") String requestId, @PathVariable("fileName") String fileName,
            @RequestHeader(value = HEADER_CLIENT_CORRELATION_ID, required = false) String correlationId,
            @RequestParam(value = "data", required = false) MultipartFile file,
            @RequestHeader(value = PURPOSE, required = false) String purpose,
            // not required here: the controller answers a missing or unknown tenant with a 400
            @RequestHeader(value = "Platform-TenantId", required = false) String tenant);
}
