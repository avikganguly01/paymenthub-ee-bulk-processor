package org.mifos.processor.bulk.validation;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.processor.bulk.closedloop.AccountCheck;
import org.mifos.processor.bulk.closedloop.AmsBankAccounts;
import org.mifos.processor.bulk.closedloop.ClosedLoopBanks;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.web.client.RestClient;

/** When account-mapper or a bank doesn't answer, the log has the kind of problem only. */
@ExtendWith(OutputCaptureExtension.class)
class UnansweredChecksTest {

    private static final String NOBODY = "http://localhost:1";

    private final RestClient http = RestClients.builder().build();

    @Test
    void aPayeeIsNotChecked(CapturedOutput log) {
        PayeeDirectory directory = new AccountMapperPayeeDirectory(http,
                new IdentityAccountMapperProperties(NOBODY, "", "", "", "", 3, Duration.ofSeconds(10)), new ObjectMapper());

        assertThat(directory.find("SocialWelfare", "27710102999")).isEqualTo(PayeeDirectory.Entry.UNAVAILABLE);
        assertThat(log).contains("HttpHostConnectException").doesNotContain("27710102999");
    }

    @Test
    void anAccountIsNotChecked(CapturedOutput log) {
        ClosedLoopBanks banks = new ClosedLoopBanks();
        banks.setAmsUrl(NOBODY);
        AmsBankAccounts accounts = new AmsBankAccounts(http, banks, new ObjectMapper());

        assertThat(accounts.status("redbank", "MSISDN", "27710102999")).isEqualTo(AccountCheck.UNAVAILABLE);
        assertThat(accounts.availableBalance("redbank", "MSISDN", "27710102999")).isEmpty();
        assertThat(log.getAll().split("HttpHostConnectException")).hasSize(3);
        assertThat(log).doesNotContain("27710102999");
    }
}
