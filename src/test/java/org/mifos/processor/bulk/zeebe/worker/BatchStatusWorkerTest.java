package org.mifos.processor.bulk.zeebe.worker;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.BatchDTO;

class BatchStatusWorkerTest {

    @Test
    void aSummaryWithoutCountsIsZeroNotAnException() {
        assertThat(BatchStatusWorker.successPercentage(null)).isZero();
        assertThat(BatchStatusWorker.successPercentage(new BatchDTO())).isZero();
    }

    @Test
    void thePercentageIsOfTheWholeBatch() {
        BatchDTO batch = new BatchDTO();
        batch.setTotal(4L);
        batch.setSuccessful(3L);

        assertThat(BatchStatusWorker.successPercentage(batch)).isEqualTo(75f);
    }
}
