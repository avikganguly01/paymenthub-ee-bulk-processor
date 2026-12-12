package org.mifos.processor.bulk.camel.processor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HANDED_OFF;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST_ELEMENT;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.Transaction;

/** PHEE-486: a handed-off row tells the paying bank's payer flow its mode, so a CLOSEDLOOP row is paid on-us only. */
class MojaloopApiPayloadTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private JsonNode payload(String paymentMode, Boolean handedOff) throws Exception {
        Transaction row = new Transaction();
        row.setPaymentMode(paymentMode);
        row.setPayerIdentifier("0423810475");
        row.setPayeeIdentifier("0423810477");
        row.setAmount("10");
        row.setCurrency("USD");
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty(TRANSACTION_LIST_ELEMENT, row);
        exchange.setProperty(HANDED_OFF, handedOff);
        MojaloopApiPayload setter = new MojaloopApiPayload();
        setter.objectMapper = objectMapper;
        return objectMapper.readTree(setter.apply(exchange));
    }

    @Test
    void aHandedOffRowCarriesItsMode() throws Exception {
        JsonNode extension = payload("CLOSEDLOOP", true).path("extensionList").path("extension");
        assertThat(extension).hasSize(1);
        assertThat(extension.get(0).path("key").asText()).isEqualTo("paymentMode");
        assertThat(extension.get(0).path("value").asText()).isEqualTo("CLOSEDLOOP");
    }

    @Test
    void anOrdinaryRowIsSentAsBefore() throws Exception {
        assertThat(payload("MOJALOOP", false).path("extensionList").isMissingNode()
                || payload("MOJALOOP", false).path("extensionList").isNull()).isTrue();
        assertThat(payload("MOJALOOP", null).path("payee").path("partyIdInfo").path("partyIdentifier").asText()).isEqualTo("0423810477");
    }
}
