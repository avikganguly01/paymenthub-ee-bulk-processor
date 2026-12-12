package org.mifos.processor.bulk.api.implementation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.utility.Tenants;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.server.ResponseStatusException;

/**
 * PHEE-515: the tenant check was commented out, so an unknown tenant started another tenant's workflow or failed later;
 * and any X-CallbackURL was accepted, including Camel endpoints. Both are refused at intake now, before anything else
 * runs (no other collaborator is set here).
 */
class BatchTransactionsIntakeTest {

    private BatchTransactionsController controller;

    @BeforeEach
    void setUp() {
        controller = new BatchTransactionsController();
        // the shipped list has spaces after the commas
        ReflectionTestUtils.setField(controller, "configuredTenants", new Tenants("greenbank, bluebank, redbank"));
        ReflectionTestUtils.setField(controller, "allowedCallbackHosts", "");
        ReflectionTestUtils.setField(controller, "blockLocalCallbackAddresses", true);
    }

    @Test
    void aMissingOrUnknownTenantIs400() {
        for (String tenant : new String[] { null, "", "nobank" }) {
            MockHttpServletResponse response = new MockHttpServletResponse();

            String body = intake(tenant, null, response);

            assertThat(response.getStatus()).as("tenant %s", tenant).isEqualTo(400);
            assertThat(body).contains("Invalid tenant").contains("Platform-TenantId");
        }
    }

    @Test
    void aCallbackUrlThatIsntHttpIs400() {
        MockHttpServletResponse response = new MockHttpServletResponse();

        String body = intake("bluebank", "direct:start-batch-process-csv", response);

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(body).contains("X-CallbackURL").contains("http or https");
    }

    @Test
    void aCallbackToTheMetadataAddressIs400() {
        MockHttpServletResponse response = new MockHttpServletResponse();

        String body = intake("bluebank", "http://169.254.169.254/latest/meta-data/", response);

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(body).contains("local address");
    }

    @Test
    void theDeprecatedBulkTransferEntryPointChecksTheTenantToo() {
        BulkTransferController bulk = new BulkTransferController();
        ReflectionTestUtils.setField(bulk, "tenants", new Tenants("greenbank, bluebank, redbank"));

        assertThatThrownBy(() -> bulk.bulkTransfer("r1", null, "f.csv", "p", "csv", "nobank")).isInstanceOf(ResponseStatusException.class)
                .hasMessageContaining("400");
    }

    private String intake(String tenant, String callbackUrl, MockHttpServletResponse response) {
        return controller.batchTransactions(new MockHttpServletRequest("POST", "/batchtransactions"), response, "req-1", "batch.csv",
                "test", "csv", tenant, null, null, callbackUrl, null, null, null);
    }
}
