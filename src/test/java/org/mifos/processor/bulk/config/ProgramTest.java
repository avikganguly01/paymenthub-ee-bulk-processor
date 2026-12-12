package org.mifos.processor.bulk.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;

/** PHEE-486: a programme's account at each contracted bank. */
class ProgramTest {

    private final Program program = new Program("SocialWelfare", "Social Welfare", "MSISDN", "0413509790",
            Map.of("redbank", new Program.Account("MSISDN", "0423810475")));

    @Test
    void aBankPaysFromTheAccountNamedForIt() {
        assertThat(program.accountAt("redbank", "greenbank").getIdentifierValue()).isEqualTo("0423810475");
    }

    @Test
    void theRegisteringInstitutionsBankPaysFromTheProgrammesOwnIdentifier() {
        Program.Account account = program.accountAt("greenbank", "greenbank");
        assertThat(account.getIdentifierType()).isEqualTo("MSISDN");
        assertThat(account.getIdentifierValue()).isEqualTo("0413509790");
    }

    @Test
    void aBankWithNoProgrammeAccountHasNone() {
        assertThat(program.accountAt("bluebank", "greenbank")).isNull();
        assertThat(program.accountAt(null, "greenbank")).isNull();
        assertThat(new Program().accountAt("bluebank", "greenbank")).isNull();
    }
}
