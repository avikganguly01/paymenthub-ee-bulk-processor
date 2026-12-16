package org.mifos.processor.bulk.zeebe.worker;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.mifos.connector.common.mojaloop.type.IdentifierType;

/** PHEE-484: the account lookup sent the party's ID type (MSISDN) as its payment modality, which is a 00-04 code. */
class AccountLookupModalityTest {

    @Test
    void theLookupSendsASpecModalityCode() {
        assertThat(AccountLookupWorker.paymentModalityFor(IdentifierType.MSISDN)).isEqualTo("01");
        assertThat(AccountLookupWorker.paymentModalityFor(IdentifierType.ACCOUNT_ID)).isEqualTo("00");
        assertThat(AccountLookupWorker.paymentModalityFor(IdentifierType.IBAN)).isEqualTo("00");
    }

    @Test
    void anIdTypeWithNoModalitySendsNoLookup() {
        assertThat(AccountLookupWorker.paymentModalityFor(IdentifierType.EMAIL)).isNull();
        assertThat(AccountLookupWorker.paymentModalityFor(null)).isNull();
    }
}
