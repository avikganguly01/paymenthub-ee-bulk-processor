package org.mifos.processor.bulk.subbatch;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.Transaction;

/** PHEE-486: a handed-off row tells the paying bank's payer flow its mode, so a CLOSEDLOOP row is paid on-us only. */
class MojaloopApiPayloadTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private JsonNode payload(String paymentMode, boolean handedOff) throws Exception {
        Transaction row = new Transaction();
        row.setPaymentMode(paymentMode);
        row.setPayerIdentifier("0423810475");
        row.setPayeeIdentifier("0423810477");
        row.setAmount("10");
        row.setCurrency("USD");
        MojaloopApiPayload setter = new MojaloopApiPayload();
        setter.objectMapper = objectMapper;
        return objectMapper.readTree(setter.apply(row, handedOff));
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
        JsonNode payload = payload("MOJALOOP", false);
        assertThat(payload.path("extensionList").isMissingNode() || payload.path("extensionList").isNull()).isTrue();
        assertThat(payload.path("payee").path("partyIdInfo").path("partyIdentifier").asText()).isEqualTo("0423810477");
    }
}
