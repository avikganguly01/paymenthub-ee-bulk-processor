package org.mifos.processor.bulk.zeebe.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The worker read "partyLookupSuccessfulTransactionAmount", which nothing sets (the approved total is published as
 * totalApprovedAmount), so every batch was authorized for amount 0.
 */
class AuthorizationWorkerAmountTest {

    @Test
    void theApprovedTotalIsAuthorized() {
        assertThat(AuthorizationWorker.amountToAuthorize(Map.of("totalApprovedAmount", "26.75", "totalAmount", 30))).isEqualTo("26.75");
    }

    @Test
    void theBatchTotalIsAuthorizedWhenNoLookupRan() {
        assertThat(AuthorizationWorker.amountToAuthorize(Map.of("totalAmount", new BigDecimal("26.75")))).isEqualTo("26.75");
        // older process instances hold the approved total as a number
        assertThat(AuthorizationWorker.amountToAuthorize(Map.of("totalApprovedAmount", 21))).isEqualTo("21");
    }

    @Test
    void withNoAmountTheJobFailsInsteadOfAuthorizingZero() {
        Map<String, Object> variables = new HashMap<>();
        variables.put("totalApprovedAmount", " ");
        assertThatThrownBy(() -> AuthorizationWorker.amountToAuthorize(variables)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("totalApprovedAmount");
    }

    // PHEE-493: an authorizer that holds accounts needs the payer's tenant; mock-payment-schema ignores it
    @org.junit.jupiter.api.Test
    void theRequestNamesThePayersTenant_whenTheBatchHasOne() {
        org.springframework.http.HttpHeaders headers = AuthorizationWorker.authorizationHeaders("4711", "http://bp/authorization/callback",
                "greenbank");
        org.assertj.core.api.Assertions.assertThat(headers.getFirst("Platform-TenantId")).isEqualTo("greenbank");
        org.assertj.core.api.Assertions.assertThat(headers.getFirst("X-Client-Correlation-ID")).isEqualTo("4711");
        org.assertj.core.api.Assertions.assertThat(headers.getContentType()).isEqualTo(org.springframework.http.MediaType.APPLICATION_JSON);
        org.assertj.core.api.Assertions.assertThat(
                AuthorizationWorker.authorizationHeaders("4711", "http://bp/authorization/callback", null).containsKey("Platform-TenantId"))
                .isFalse();
    }
}
