package org.mifos.processor.bulk.callback;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.impl.ZeebeObjectMapper;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.RejectedPayee;

/**
 * A payee the batch account lookup can't resolve is left out and the rest are paid (as before); the source is now told
 * which, with a reason (PHEE-542).
 */
class RejectedPayeesTest {

    private static final RejectedPayee ONE = new RejectedPayee("r2", "0423999999", "RJCT", "AC03", RejectedPayee.NOT_REGISTERED, "10",
            "USD");

    @Test
    void whatZeebesMapperWritesReadsBackAsRejectedPayees() {
        // the route sets the variable through the Zeebe client; the send-callback job gets it back as JSON maps
        ZeebeObjectMapper zeebe = new ZeebeObjectMapper();
        Object fromZeebe = zeebe.fromJsonAsMap(zeebe.toJson(Map.of("rejectedPayees", List.of(ONE)))).get("rejectedPayees");

        assertThat(ClientCallbacks.rejectedPayees(fromZeebe)).containsExactly(ONE);
        assertThat(ClientCallbacks.rejectedPayees(null)).isEmpty();
        assertThat(ClientCallbacks.rejectedPayees(List.of())).isEmpty();
    }

    @Test
    void anUnreadableValueIsLeftOut_andTheCallbackStillGoes() {
        assertThat(ClientCallbacks.callback("c1", "b1", "done", List.of("not a payee")).getMessage()).isEqualTo("done");
        // a field added later doesn't break an older reader
        Object withExtra = List.of(Map.of("instructionID", "r2", "payeeFunctionalID", "0423999999", "status", "RJCT", "reasonCode", "AC03",
                "failureReason", RejectedPayee.NOT_REGISTERED, "amount", "10", "currency", "USD", "newField", "x"));
        assertThat(ClientCallbacks.rejectedPayees(withExtra)).containsExactly(ONE);
    }

    @Test
    void theCallbackBodyUsesTheSpecsNames_onlyWhenThereAreRejections() {
        ObjectMapper objectMapper = new ObjectMapper();
        JsonNode plain = objectMapper.valueToTree(ClientCallbacks.callback("c1", "b1", "done", null));
        assertThat(plain.has("numberOfFailedCases")).isFalse();
        assertThat(plain.has("failedAccountLookups")).isFalse();
        assertThat(plain.has("clientCorrelationId")).isTrue();

        JsonNode withRejections = objectMapper.valueToTree(ClientCallbacks.callback("c1", "b1", "done",
                new ZeebeObjectMapper().fromJsonAsMap(new ZeebeObjectMapper().toJson(Map.of("v", List.of(ONE)))).get("v")));
        assertThat(withRejections.get("numberOfFailedCases").asInt()).isEqualTo(1);
        assertThat(withRejections.get("failedAccountLookups").get(0).get("instructionID").asText()).isEqualTo("r2");
        assertThat(withRejections.get("failedAccountLookups").get(0).get("reasonCode").asText()).isEqualTo("AC03");
    }
}
