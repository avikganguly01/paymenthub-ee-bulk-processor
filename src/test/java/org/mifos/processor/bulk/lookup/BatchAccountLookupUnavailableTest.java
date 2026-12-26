package org.mifos.processor.bulk.lookup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_RETRY_DELAY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * PHEE-505: when account-mapper can't reach the AMS, its batch callback says ACCOUNT_VALIDATION_UNAVAILABLE with no
 * payees. That empty list was read as "none found": every payee was reported to the source as not found. Now the lookup
 * is retried, and after the last attempt the batch fails as BATCH_ACCOUNT_LOOKUP_FAILED.
 */
class BatchAccountLookupUnavailableTest {

    private static final String UNAVAILABLE = "ACCOUNT_VALIDATION_UNAVAILABLE";
    private static final Duration FIRST_DELAY = Duration.ofSeconds(10);

    @Test
    void theCallbacksErrorCodeIsRead() {
        ObjectMapper objectMapper = new ObjectMapper();

        assertThat(AccountLookups.errorCodeOf(objectMapper,
                "{\"requestID\":\"1\",\"beneficiaryDTOList\":[],\"errorCode\":\"ACCOUNT_VALIDATION_UNAVAILABLE\"}")).isEqualTo(UNAVAILABLE);
        assertThat(AccountLookups.errorCodeOf(objectMapper, "{\"requestId\":\"1\",\"beneficiaryDTOList\":[]}")).isNull();
        assertThat(AccountLookups.errorCodeOf(objectMapper, null)).isNull();
        assertThat(AccountLookups.errorCodeOf(objectMapper, "not json")).isNull();
    }

    @Test
    void theFirstUnavailableAttemptsAreRetriedEachWaitTwiceTheLast() {
        Map<String, Object> first = new HashMap<>();
        AccountLookups.recordLookupFailure(first, UNAVAILABLE, 1, 3, FIRST_DELAY);
        assertThat(first).containsEntry(BATCH_ACCOUNT_LOOKUP_RETRY, true).containsEntry(BATCH_ACCOUNT_LOOKUP_RETRY_DELAY, "PT10S")
                .doesNotContainKey(PARTY_LOOKUP_FAILED);

        Map<String, Object> second = new HashMap<>();
        AccountLookups.recordLookupFailure(second, UNAVAILABLE, 2, 3, FIRST_DELAY);
        assertThat(second).containsEntry(BATCH_ACCOUNT_LOOKUP_RETRY, true).containsEntry(BATCH_ACCOUNT_LOOKUP_RETRY_DELAY, "PT20S");
    }

    @Test
    void afterTheLastAttemptTheBatchFailsAsNotLookedUp() {
        Map<String, Object> variables = new HashMap<>();

        AccountLookups.recordLookupFailure(variables, UNAVAILABLE, 3, 3, FIRST_DELAY);

        assertThat(variables).containsEntry(BATCH_ACCOUNT_LOOKUP_RETRY, false).containsEntry(PARTY_LOOKUP_FAILED, true)
                .containsEntry(ERROR_CODE, "BATCH_ACCOUNT_LOOKUP_FAILED");
        assertThat((String) variables.get(ERROR_DESCRIPTION)).contains("unavailable").contains("3 attempt");
    }

    @Test
    void anotherErrorFailsTheBatchWithoutRetrying() {
        Map<String, Object> variables = new HashMap<>();

        AccountLookups.recordLookupFailure(variables, "SOMETHING_ELSE", 1, 3, FIRST_DELAY);

        assertThat(variables).containsEntry(BATCH_ACCOUNT_LOOKUP_RETRY, false).containsEntry(PARTY_LOOKUP_FAILED, true)
                .containsEntry(ERROR_CODE, "BATCH_ACCOUNT_LOOKUP_FAILED");
    }

    @Test
    void eachLookupJobCountsItsAttempt() {
        assertThat(AccountLookups.nextAttempt(null)).isEqualTo(1);
        assertThat(AccountLookups.nextAttempt(1)).isEqualTo(2);
        assertThat(AccountLookups.nextAttempt(2L)).isEqualTo(3);
    }
}
