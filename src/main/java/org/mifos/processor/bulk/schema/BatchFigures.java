package org.mifos.processor.bulk.schema;

import java.math.BigDecimal;

/**
 * A batch's figures from the operations app's summary, kept as a Zeebe variable for the GovStack status push
 * (PHEE-492). Amounts are plain decimal strings: Zeebe would hold a JSON number as a double.
 */
public record BatchFigures(Long total, Long failed, Long completed, String totalAmount, String completedAmount, String ongoingAmount,
        String failedAmount, String resultFile, String resultGeneratedAt) {

    public static BatchFigures of(BatchDTO summary) {
        return new BatchFigures(summary.getTotal(), summary.getFailed(), summary.getSuccessful(), plain(summary.getTotalAmount()),
                plain(summary.getSuccessfulAmount()), plain(summary.getPendingAmount()), plain(summary.getFailedAmount()),
                summary.getFile(), summary.getResultGeneratedAt());
    }

    private static String plain(BigDecimal amount) {
        return amount == null ? null : amount.toPlainString();
    }
}
