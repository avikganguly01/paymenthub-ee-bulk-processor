package org.mifos.processor.bulk.intake;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.config.BudgetAccountConfig;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.config.RegisteringInstitutionConfig;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Headers;
import org.springframework.test.util.ReflectionTestUtils;

/** PHEE-486: a crediting batch handed to a bank is paid from the programme's account at that bank. */
class ProcessorStartRouteServicePayerTest {

    private final BatchIntake intake = new BatchIntake();

    ProcessorStartRouteServicePayerTest() {
        RegisteringInstitutionConfig greenbank = new RegisteringInstitutionConfig();
        greenbank.setId("greenbank");
        greenbank.setPrograms(List.of(new Program("SocialWelfare", "Social Welfare", "MSISDN", "0413509790",
                Map.of("redbank", new Program.Account("MSISDN", "0423810475")))));
        BudgetAccountConfig config = new BudgetAccountConfig();
        config.setRegisteringInstitutions(List.of(greenbank));
        ReflectionTestUtils.setField(intake, "budgetAccounts", config);
    }

    private final Transaction row = new Transaction();

    private static Headers.HeaderBuilder request(String tenant) {
        return new Headers.HeaderBuilder().addHeader("Platform-TenantId", tenant).addHeader("X-Program-ID", "SocialWelfare");
    }

    private boolean updated(Headers.HeaderBuilder request) {
        row.setPayerIdentifierType("MSISDN");
        row.setPayerIdentifier("0413509790");
        return intake.updateIncomingData(request.build(), List.of(row)) != null;
    }

    @Test
    void theProgrammeTenantPaysFromTheProgrammesOwnAccount() {
        assertThat(updated(request("greenbank").addHeader("X-Registering-Institution-ID", "greenbank"))).isTrue();
        assertThat(row.getPayerIdentifier()).isEqualTo("0413509790");
    }

    @Test
    void aPayingBankPaysFromTheProgrammesAccountThere() {
        assertThat(updated(
                request("redbank").addHeader("X-Program-Batch-ID", "programme-batch").addHeader("X-Program-Institution-ID", "greenbank")))
                .isTrue();
        assertThat(row.getPayerIdentifier()).isEqualTo("0423810475");
    }

    @Test
    void aPayingBankWithNoProgrammeAccountLeavesThePayers() {
        assertThat(updated(
                request("bluebank").addHeader("X-Program-Batch-ID", "programme-batch").addHeader("X-Program-Institution-ID", "greenbank")))
                .isFalse();
    }

    @Test
    void anUnconfiguredInstitutionChangesNothing() {
        assertThat(updated(request("redbank").addHeader("X-Registering-Institution-ID", "redbank"))).isFalse();
    }
}
