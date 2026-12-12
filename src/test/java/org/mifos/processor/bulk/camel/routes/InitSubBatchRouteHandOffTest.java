package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HANDED_OFF;
import static org.mifos.processor.bulk.camel.config.CamelProperties.IS_PAYMENT_MODE_VALID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYMENT_MODE_TYPE;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REQUEST_MODE;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TENANT_NAME;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST_LENGTH;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYMENT_MODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PROGRAM_BATCH_ID;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.mifos.processor.bulk.config.PaymentModeType;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Tenants;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-486: a CLOSEDLOOP crediting batch goes to its payee bank's tenant, and that tenant pays it (each row through its
 * payer flow) instead of handing it off again.
 */
class InitSubBatchRouteHandOffTest {

    private CamelContext camelContext;
    private final PaymentModeConfiguration modes = new PaymentModeConfiguration();
    private final Tenants tenants = new Tenants("greenbank, bluebank, redbank");
    private final List<String> payeeDfspHeaders = new ArrayList<>();

    private static PaymentModeMapping mode(String id, PaymentModeType type, String endpoint) {
        PaymentModeMapping mapping = new PaymentModeMapping();
        mapping.setId(id);
        mapping.setType(type);
        mapping.setEndpoint(endpoint);
        return mapping;
    }

    @BeforeEach
    void setUp() throws Exception {
        modes.setMappings(new java.util.ArrayList<>(List.of(mode("MOJALOOP", PaymentModeType.PAYMENT, "/channel/transfer"),
                mode("CLOSEDLOOP", PaymentModeType.BULK, "bulk_connector_{MODE}-{dfspid}"),
                mode("SLCB", PaymentModeType.BULK, "bulk_connector_{MODE}-{dfspid}"))));
        InitSubBatchRoute route = new InitSubBatchRoute();
        ReflectionTestUtils.setField(route, "paymentModeConfiguration", modes);
        camelContext = new DefaultCamelContext();
        camelContext.addRoutes(route);
        // stand in for the payload setter and the channel call, keeping each row's payee DFSP header
        AdviceWith.adviceWith(camelContext, "direct:start-flow-step3", r -> {
            r.weaveByToUri("direct:dynamic-payload-setter").remove();
            r.weaveByToUri("direct:external-api-call").replace().process(exchange -> {
                payeeDfspHeaders.add(exchange.getIn().getHeader("X-PayeeDFSP-ID", String.class));
                exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 200);
            });
        });
        camelContext.start();
    }

    @AfterEach
    void tearDown() {
        camelContext.stop();
    }

    private Exchange validate(String paymentMode, boolean handedOff) {
        Exchange exchange = new DefaultExchange(camelContext);
        exchange.setProperty(PAYMENT_MODE, paymentMode);
        exchange.setProperty(HANDED_OFF, handedOff);
        camelContext.createProducerTemplate().send("direct:validate-payment-mode", exchange);
        assertThat(exchange.getException()).isNull();
        return exchange;
    }

    @Test
    void theProgrammeTenantHandsAClosedLoopBatchOff() {
        Exchange exchange = validate("closedloop", false);
        assertThat(exchange.getProperty(IS_PAYMENT_MODE_VALID)).isEqualTo(true);
        assertThat(exchange.getProperty(PAYMENT_MODE_TYPE)).isEqualTo(PaymentModeType.BULK);
        assertThat(exchange.getProperty(REQUEST_MODE)).isEqualTo("closedloop");
    }

    @Test
    void thePayingTenantPaysAHandedOffBatchThroughItsPayerFlow() {
        Exchange exchange = validate("CLOSEDLOOP", true);
        assertThat(exchange.getProperty(IS_PAYMENT_MODE_VALID)).isEqualTo(true);
        assertThat(exchange.getProperty(PAYMENT_MODE_TYPE)).isEqualTo(PaymentModeType.PAYMENT);
        assertThat(exchange.getProperty(REQUEST_MODE)).isEqualTo("MOJALOOP");
    }

    @Test
    void aPaymentModeIsUnchangedWhenHandedOff() {
        Exchange exchange = validate("MOJALOOP", true);
        assertThat(exchange.getProperty(PAYMENT_MODE_TYPE)).isEqualTo(PaymentModeType.PAYMENT);
        assertThat(exchange.getProperty(REQUEST_MODE)).isEqualTo("MOJALOOP");
    }

    @Test
    void aHandedOffBatchFailsWhenThereIsNoPaymentModeToPayItWith() {
        modes.getMappings().removeIf(mapping -> mapping.getId().equals("MOJALOOP"));
        assertThat(validate("CLOSEDLOOP", true).getProperty(IS_PAYMENT_MODE_VALID)).isEqualTo(false);
    }

    @Test
    void onlyAnOnUsOnlyModeIsPaidHereWhenHandedOff() {
        Exchange exchange = validate("SLCB", true);
        assertThat(exchange.getProperty(PAYMENT_MODE_TYPE)).isEqualTo(PaymentModeType.BULK);
        assertThat(exchange.getProperty(REQUEST_MODE)).isEqualTo("SLCB");
    }

    @Test
    void aHandedOffRowIsSentToThisBank_notThePayeeDfspThePartyLookupFound() {
        Transaction row = new Transaction();
        row.setRequestId("request-0");
        row.setPayeeDfspId("bluebank");
        Exchange exchange = new DefaultExchange(camelContext);
        exchange.setProperty(PAYMENT_MODE_TYPE, PaymentModeType.PAYMENT);
        exchange.setProperty(HANDED_OFF, true);
        exchange.setProperty(TENANT_NAME, "redbank");
        exchange.setProperty(TRANSACTION_LIST, List.of(row));
        exchange.setProperty(TRANSACTION_LIST_LENGTH, 1);
        camelContext.createProducerTemplate().send("direct:start-workflow-step3", exchange);
        assertThat(exchange.getException()).isNull();
        assertThat(payeeDfspHeaders).containsExactly("redbank");
    }

    @Test
    void aBatchIsHandedOffWhenItsIntakeNamedTheProgrammeBatch() {
        Map<String, Object> variables = new HashMap<>();
        assertThat(InitSubBatchRoute.isHandedOff(variables)).isFalse();
        variables.put(PROGRAM_BATCH_ID, " ");
        assertThat(InitSubBatchRoute.isHandedOff(variables)).isFalse();
        variables.put(PROGRAM_BATCH_ID, "4a1c-programme-batch");
        assertThat(InitSubBatchRoute.isHandedOff(variables)).isTrue();
    }

    @Test
    void eachCreditingBatchGoesToItsPayeeBank() {
        assertThat(InitSubBatchRoute.handOffTenant("bluebank", "greenbank", "redbank", tenants)).isEqualTo("bluebank");
        assertThat(InitSubBatchRoute.handOffTenant(null, "greenbank", "redbank", tenants)).isEqualTo("greenbank");
        assertThat(InitSubBatchRoute.handOffTenant("", null, "redbank", tenants)).isEqualTo("redbank");
    }

    @Test
    void aPayeeBankThatIsNotATenantHere_getsTheFallback_whichRefusesEachRow() {
        assertThat(InitSubBatchRoute.handOffTenant("switchonlybank", null, "greenbank", tenants)).isEqualTo("greenbank");
    }
}
