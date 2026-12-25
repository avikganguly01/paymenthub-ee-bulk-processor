package org.mifos.processor.bulk.steps;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.SubBatchEntity;
import org.mifos.processor.bulk.schema.Transaction;

/**
 * PHEE-531: generating a sub-batch's entity summed its amounts with Long.parseLong, so any sub-batch with an amount
 * such as 10.50 threw NumberFormatException and failed the whole batch at splitting.
 */
class SplittingDecimalAmountTest {

    private static Transaction row(String amount) {
        Transaction row = new Transaction();
        row.setAmount(amount);
        return row;
    }

    @Test
    void aSubBatchWithDecimalAmountsGetsTheirExactTotal() {
        SubBatchEntity subBatch = Splitting.entity(Map.of("batchId", "B1"), "sub-batch-1.csv", List.of(row("10.50"), row("16.25")));

        assertThat(subBatch.getTotalAmount()).isEqualByComparingTo("26.75");
        assertThat(subBatch.getOngoingAmount()).isEqualByComparingTo("26.75");
    }
}
