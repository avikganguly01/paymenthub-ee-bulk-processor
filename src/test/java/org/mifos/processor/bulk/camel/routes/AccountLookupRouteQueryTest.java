package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * PHEE-515 (review): the payee identifier went into a toD endpoint URI as it was, so it could add endpoint options or
 * {{property}} placeholders. It's an encoded query string for a fixed endpoint now.
 */
class AccountLookupRouteQueryTest {

    @Test
    void valuesAreEncodedSoTheyCantAddOptionsOrPlaceholders() {
        String query = AccountLookupRoute.accountLookupQuery("1&proxyAuthHost=evil.example&x={{operations-app.password}}", "00", "42");

        assertThat(query).isEqualTo("payeeIdentity=1%26proxyAuthHost%3Devil.example%26x%3D%7B%7Boperations-app.password%7D%7D"
                + "&paymentModality=00&requestId=42");
        assertThat(query.split("&")).hasSize(3);
    }

    @Test
    void anOrdinaryIdentifierIsUnchanged() {
        assertThat(AccountLookupRoute.accountLookupQuery("0495822412", "MSISDN", "7"))
                .isEqualTo("payeeIdentity=0495822412&paymentModality=MSISDN&requestId=7");
    }
}
