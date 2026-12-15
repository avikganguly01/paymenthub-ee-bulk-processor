package org.mifos.processor.bulk.schema;

import java.math.BigDecimal;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
public class BatchDTO {

    private String batchId;

    private String requestId;

    private Long total;

    private Long ongoing;

    private Long failed;

    private Long successful;

    private BigDecimal totalAmount;

    private BigDecimal successfulAmount;

    private BigDecimal pendingAmount;

    private BigDecimal failedAmount;

    /**
     * Transfers whose outcome is unknown: Payment Hub doesn't know whether the switch committed them, and an operator
     * has to decide (PHEE-477). Counted in total, not in the other counts. Declared so the batch summary still parses:
     * this class is unmarshalled strictly, and an unknown field fails the aggregate job.
     */
    private Long unknown;

    private BigDecimal unknownAmount;

    private String file;

    private String notes;

    private String createdAt;

    private String status;

    private String modes;

    private String purpose;

    private String failPercentage;

    private String successPercentage;

    private String registeringInstitutionId;

    private String payerFsp;

    private String correlationId;

    /** When the operations app wrote the batch's result file (ISO 8601), or null (PHEE-492). */
    private String resultGeneratedAt;

}
