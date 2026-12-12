package org.mifos.processor.bulk.connectors.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.camel.config.CamelProperties.IS_UPDATED;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PROGRAM_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PROGRAM_INSTITUTION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.RESULT_TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TENANT_NAME;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PROGRAM_BATCH_ID;

import java.util.List;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.config.BudgetAccountConfig;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.config.RegisteringInstitutionConfig;
import org.mifos.processor.bulk.schema.Transaction;
import org.springframework.test.util.ReflectionTestUtils;

/** PHEE-486: a crediting batch handed to a bank is paid from the programme's account at that bank. */
class ProcessorStartRouteServicePayerTest {

    private final ProcessorStartRouteService service = new ProcessorStartRouteService();

    ProcessorStartRouteServicePayerTest() {
        RegisteringInstitutionConfig greenbank = new RegisteringInstitutionConfig();
        greenbank.setId("greenbank");
        greenbank.setPrograms(List.of(new Program("SocialWelfare", "Social Welfare", "MSISDN", "0413509790",
                Map.of("redbank", new Program.Account("MSISDN", "0423810475")))));
        BudgetAccountConfig config = new BudgetAccountConfig();
        config.setRegisteringInstitutions(List.of(greenbank));
        ReflectionTestUtils.setField(service, "budgetAccountConfig", config);
    }

    private static Exchange exchange(String tenant) {
        Transaction row = new Transaction();
        row.setPayerIdentifierType("MSISDN");
        row.setPayerIdentifier("0413509790");
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty(TENANT_NAME, tenant);
        exchange.setProperty(PROGRAM_ID, "SocialWelfare");
        exchange.setProperty(TRANSACTION_LIST, List.of(row));
        return exchange;
    }

    @SuppressWarnings("unchecked")
    private static String payer(Exchange exchange) {
        return ((List<Transaction>) exchange.getProperty(RESULT_TRANSACTION_LIST)).get(0).getPayerIdentifier();
    }

    @Test
    void theProgrammeTenantPaysFromTheProgrammesOwnAccount() {
        Exchange exchange = exchange("greenbank");
        exchange.setProperty(REGISTERING_INSTITUTE_ID, "greenbank");
        service.updateIncomingData(exchange);
        assertThat(exchange.getProperty(IS_UPDATED)).isEqualTo(true);
        assertThat(payer(exchange)).isEqualTo("0413509790");
    }

    @Test
    void aPayingBankPaysFromTheProgrammesAccountThere() {
        Exchange exchange = exchange("redbank");
        exchange.setProperty(PROGRAM_BATCH_ID, "programme-batch");
        exchange.setProperty(PROGRAM_INSTITUTION_ID, "greenbank");
        service.updateIncomingData(exchange);
        assertThat(exchange.getProperty(IS_UPDATED)).isEqualTo(true);
        assertThat(payer(exchange)).isEqualTo("0423810475");
    }

    @Test
    void aPayingBankWithNoProgrammeAccountLeavesThePayers() {
        Exchange exchange = exchange("bluebank");
        exchange.setProperty(PROGRAM_BATCH_ID, "programme-batch");
        exchange.setProperty(PROGRAM_INSTITUTION_ID, "greenbank");
        service.updateIncomingData(exchange);
        assertThat(exchange.getProperty(IS_UPDATED)).isEqualTo(false);
    }

    @Test
    void anUnconfiguredInstitutionChangesNothing() {
        Exchange exchange = exchange("redbank");
        exchange.setProperty(REGISTERING_INSTITUTE_ID, "redbank");
        service.updateIncomingData(exchange);
        assertThat(exchange.getProperty(IS_UPDATED)).isEqualTo(false);
    }
}
