package org.mifos.processor.bulk.zeebe.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * PHEE-511: the BPMN gateway after the batch lookup reads partyLookupFailed, so it's set on success as well as on
 * failure, and a failure says why.
 */
class BatchAccountLookupWorkerOutcomeTest {

    @Test
    void aStartedLookupSetsTheFlagToFalse() {
        Map<String, Object> variables = new HashMap<>();

        BatchAccountLookupWorker.recordOutcome(variables, null);

        assertThat(variables).containsEntry(PARTY_LOOKUP_FAILED, false).doesNotContainKey(ERROR_CODE);
    }

    @Test
    void aFailedLookupSetsTheFlagAndTheReason() {
        Map<String, Object> variables = new HashMap<>();

        BatchAccountLookupWorker.recordOutcome(variables,
                new IllegalStateException("account-mapper answered 503 to the batch account lookup"));

        assertThat(variables).containsEntry(PARTY_LOOKUP_FAILED, true).containsEntry(ERROR_CODE, "BATCH_ACCOUNT_LOOKUP_FAILED");
        assertThat((String) variables.get(ERROR_DESCRIPTION)).contains("503");
    }
}
