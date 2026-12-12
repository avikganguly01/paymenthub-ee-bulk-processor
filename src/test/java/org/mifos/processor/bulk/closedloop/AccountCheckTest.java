package org.mifos.processor.bulk.closedloop;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.closedloop.AccountCheck.Outcome;

/** PHEE-486: Fineract's interop status codes, as connector-ams-mifosx returns them. */
class AccountCheckTest {

    @Test
    void onlyAnActiveAccountNotBlockedForCreditsCanReceive() {
        assertThat(AccountCheck.of("savingsAccountStatusType.active", "SavingsAccountSubStatusEnum.none").outcome())
                .isEqualTo(Outcome.CAN_RECEIVE);
        assertThat(AccountCheck.of("savingsAccountStatusType.active", "SavingsAccountSubStatusEnum.blockDebit").outcome())
                .isEqualTo(Outcome.CAN_RECEIVE);
        assertThat(AccountCheck.of("savingsAccountStatusType.active", "SavingsAccountSubStatusEnum.block").outcome())
                .isEqualTo(Outcome.BLOCKED);
        assertThat(AccountCheck.of("savingsAccountStatusType.active", "SavingsAccountSubStatusEnum.blockCredit").outcome())
                .isEqualTo(Outcome.BLOCKED);
        assertThat(AccountCheck.of("savingsAccountStatusType.closed", null).outcome()).isEqualTo(Outcome.CLOSED);
        assertThat(AccountCheck.of("savingsAccountStatusType.approved", null).outcome()).isEqualTo(Outcome.NOT_ACTIVE);
        assertThat(AccountCheck.of(null, null).outcome()).isEqualTo(Outcome.NOT_ACTIVE);
    }

    @Test
    void theClosedLoopBanksDefaultToThisPaymentHubsAccountService() {
        ClosedLoopBanks banks = new ClosedLoopBanks();
        ClosedLoopBanks.Bank other = new ClosedLoopBanks.Bank();
        other.setAmsUrl("https://ams.other-hub.example");
        banks.getBanks().put("bluebank", other);

        assertThat(banks.amsUrlOf("redbank")).isEqualTo("http://paymenthub-ee-connector-ams-mifosx:70");
        assertThat(banks.amsUrlOf("bluebank")).isEqualTo("https://ams.other-hub.example");
    }
}
