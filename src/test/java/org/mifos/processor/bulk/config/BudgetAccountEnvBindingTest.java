package org.mifos.processor.bulk.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/**
 * PHEE-486: how a deployment (a Kubernetes CR's environment) gives a programme its account at each contracted bank.
 * Spring drops the dash of {@code budget-account}, so the variables start {@code BUDGETACCOUNT_}, and the bank is the
 * map key.
 */
class BudgetAccountEnvBindingTest {

    private static BudgetAccountConfig bind(Map<String, Object> env) {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, env));
        return new Binder(ConfigurationPropertySources.get(environment)).bind("budget-account", BudgetAccountConfig.class).get();
    }

    @Test
    void aProgrammesBankAccountsBindFromTheEnvironment() {
        String program = "BUDGETACCOUNT_REGISTERINGINSTITUTIONS_0_PROGRAMS_0_";
        BudgetAccountConfig config = bind(Map.of("BUDGETACCOUNT_REGISTERINGINSTITUTIONS_0_ID", "greenbank", program + "ID", "SocialWelfare",
                program + "IDENTIFIERTYPE", "MSISDN", program + "IDENTIFIERVALUE", "0413509790", program + "BANKS_REDBANK_IDENTIFIERTYPE",
                "MSISDN", program + "BANKS_REDBANK_IDENTIFIERVALUE", "0423810475"));

        Program socialWelfare = config.getByRegisteringInstituteId("greenbank").getByProgramId("SocialWelfare");
        assertThat(socialWelfare.accountAt("redbank", "greenbank").getIdentifierValue()).isEqualTo("0423810475");
        assertThat(socialWelfare.accountAt("greenbank", "greenbank").getIdentifierValue()).isEqualTo("0413509790");
    }
}
