package org.mifos.processor.bulk.subbatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.config.ExternalApiPayloadConfig;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.mifos.processor.bulk.config.PaymentModeType;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Tenants;
import org.mockito.ArgumentCaptor;

/**
 * PHEE-486: a CLOSEDLOOP crediting batch goes to its payee bank's tenant, and that tenant pays it (each row through its
 * payer flow) instead of handing it off again.
 */
class HandedOffSubBatchTest {

    private final PaymentModeConfiguration modes = new PaymentModeConfiguration();
    private final Tenants tenants = new Tenants("greenbank, bluebank, redbank");
    private final BatchFiles files = mock(BatchFiles.class);
    private final ExternalApiPayloadConfig payloads = mock(ExternalApiPayloadConfig.class);
    private final ChannelClient channel = mock(ChannelClient.class);
    private final SubBatches subBatches = new SubBatches(files, modes, payloads, channel, null, null);

    @BeforeEach
    void theModes() {
        modes.setMappings(new ArrayList<>(List.of(mode("MOJALOOP", PaymentModeType.PAYMENT, "/channel/transfer"),
                mode("CLOSEDLOOP", PaymentModeType.BULK, "bulk_connector_{MODE}-{dfspid}"),
                mode("SLCB", PaymentModeType.BULK, "bulk_connector_{MODE}-{dfspid}"))));
    }

    private static PaymentModeMapping mode(String id, PaymentModeType type, String endpoint) {
        PaymentModeMapping mapping = new PaymentModeMapping();
        mapping.setId(id);
        mapping.setType(type);
        mapping.setEndpoint(endpoint);
        return mapping;
    }

    @Test
    void theProgrammeTenantHandsAClosedLoopBatchOff() {
        assertThat(subBatches.requestMode("closedloop", false).getType()).isEqualTo(PaymentModeType.BULK);
        assertThat(subBatches.requestMode("closedloop", false).getId()).isEqualTo("CLOSEDLOOP");
    }

    @Test
    void thePayingTenantPaysAHandedOffBatchThroughItsPayerFlow() {
        assertThat(subBatches.requestMode("CLOSEDLOOP", true).getId()).isEqualTo("MOJALOOP");
    }

    @Test
    void aPaymentModeIsUnchangedWhenHandedOff() {
        assertThat(subBatches.requestMode("MOJALOOP", true).getId()).isEqualTo("MOJALOOP");
    }

    @Test
    void aHandedOffBatchFailsWhenThereIsNoPaymentModeToPayItWith() {
        modes.getMappings().removeIf(mapping -> mapping.getId().equals("MOJALOOP"));

        assertThat(subBatches.requestMode("CLOSEDLOOP", true)).isNull();
    }

    @Test
    void onlyAnOnUsOnlyModeIsPaidHereWhenHandedOff() {
        assertThat(subBatches.requestMode("SLCB", true).getId()).isEqualTo("SLCB");
    }

    /** Not to the bank that the party lookup found. */
    @Test
    void aHandedOffRowGoesToThisBankWithItsProgrammeBatch() {
        assertThat(headersSent(Map.of("programBatchId", "programme-1"))).containsEntry("X-PayeeDFSP-ID", "redbank")
                .containsEntry("X-Program-Batch-ID", "programme-1");
    }

    @Test
    void anyOtherRowGoesWithoutOne() {
        assertThat(headersSent(Map.of())).containsEntry("X-PayeeDFSP-ID", "bluebank").doesNotContainKey("X-Program-Batch-ID");
    }

    private Map<String, String> headersSent(Map<String, Object> more) {
        Transaction row = new Transaction();
        row.setRequestId("r-1");
        row.setPaymentMode("MOJALOOP");
        row.setAmount("7");
        row.setPayeeDfspId("bluebank");
        when(files.rows("s.csv")).thenReturn(List.of(row));
        when(payloads.getApiPayloadSetter("MOJALOOP")).thenReturn((transaction, handedOff) -> "{}");
        when(channel.send(any(), any(), any())).thenReturn(ChannelClient.Answer.SENT);
        Map<String, Object> variables = new HashMap<>(more);
        variables.putAll(Map.of("tenantId", "redbank", "subBatches", List.of("s.csv")));

        subBatches.run(variables, new HashMap<>());

        ArgumentCaptor<Map<String, String>> headers = ArgumentCaptor.captor();
        verify(channel).send(eq("/channel/transfer"), headers.capture(), eq("{}"));
        return headers.getValue();
    }

    @Test
    void aBatchIsHandedOffWhenItsIntakeNamedTheProgrammeBatch() {
        assertThat(SubBatches.isHandedOff(Map.of())).isFalse();
        assertThat(SubBatches.isHandedOff(Map.of("programBatchId", " "))).isFalse();
        assertThat(SubBatches.isHandedOff(Map.of("programBatchId", "4a1c-programme-batch"))).isTrue();
    }

    @Test
    void eachCreditingBatchGoesToItsPayeeBank() {
        assertThat(HandOver.handOffTenant("bluebank", "greenbank", "redbank", tenants)).isEqualTo("bluebank");
        assertThat(HandOver.handOffTenant(null, "greenbank", "redbank", tenants)).isEqualTo("greenbank");
        assertThat(HandOver.handOffTenant("", null, "redbank", tenants)).isEqualTo("redbank");
    }

    @Test
    void aPayeeBankThatIsNotATenantHere_getsTheFallback_whichRefusesEachRow() {
        assertThat(HandOver.handOffTenant("switchonlybank", null, "greenbank", tenants)).isEqualTo("greenbank");
    }
}
