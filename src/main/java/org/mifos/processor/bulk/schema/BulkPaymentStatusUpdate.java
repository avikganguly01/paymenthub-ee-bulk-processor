package org.mifos.processor.bulk.schema;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import java.math.BigDecimal;
import java.util.List;

/**
 * The batch status push to a GovStack source: GovStack Payments BB {@code BulkPaymentStatusUpdate.yml} v1.0.3
 * (PHEE-492). Every spec field is written even when null: the spec requires the keys, and {@code result_file} is null
 * for a batch with no result file yet. The rejected payees follow as PH-EE's extension, absent when there are none
 * (PHEE-542).
 */
@JsonInclude(JsonInclude.Include.ALWAYS)
@JsonPropertyOrder({ "requestId", "batchId", "TotalTransactions", "failed", "completed", "totalAmount", "completed_amount",
        "ongoing_amount", "failed_amount", "result_file", "resultGeneratedAt", "note", "numberOfFailedCases", "failedAccountLookups" })
public record BulkPaymentStatusUpdate(@JsonProperty("requestId") String requestId, @JsonProperty("batchId") String batchId,
        @JsonProperty("TotalTransactions") Long totalTransactions, @JsonProperty("failed") Long failed,
        @JsonProperty("completed") Long completed, @JsonProperty("totalAmount") BigDecimal totalAmount,
        @JsonProperty("completed_amount") BigDecimal completedAmount, @JsonProperty("ongoing_amount") BigDecimal ongoingAmount,
        @JsonProperty("failed_amount") BigDecimal failedAmount, @JsonProperty("result_file") String resultFile,
        @JsonProperty("resultGeneratedAt") String resultGeneratedAt, @JsonProperty("note") String note,
        @JsonProperty("numberOfFailedCases") @JsonInclude(JsonInclude.Include.NON_NULL) Integer numberOfFailedCases,
        @JsonProperty("failedAccountLookups") @JsonInclude(JsonInclude.Include.NON_NULL) List<RejectedPayee> failedAccountLookups) {

    /** The push for a batch: its figures when the summary was read, else null figures; the rejected payees, if any. */
    public static BulkPaymentStatusUpdate of(String requestId, String batchId, BatchFigures figures, String note,
            List<RejectedPayee> rejected) {
        BatchFigures f = figures == null ? new BatchFigures(null, null, null, null, null, null, null, null, null) : figures;
        boolean none = rejected == null || rejected.isEmpty();
        return new BulkPaymentStatusUpdate(requestId, batchId, f.total(), f.failed(), f.completed(), decimal(f.totalAmount()),
                decimal(f.completedAmount()), decimal(f.ongoingAmount()), decimal(f.failedAmount()), f.resultFile(), f.resultGeneratedAt(),
                note, none ? null : rejected.size(), none ? null : rejected);
    }

    private static BigDecimal decimal(String amount) {
        return amount == null || amount.isBlank() ? null : new BigDecimal(amount);
    }
}
