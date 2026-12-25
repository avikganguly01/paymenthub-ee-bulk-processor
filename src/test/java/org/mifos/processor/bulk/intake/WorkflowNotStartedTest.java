package org.mifos.processor.bulk.intake;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.properties.PollingApiProperties;
import org.mifos.processor.bulk.properties.TenantImplementation;
import org.mifos.processor.bulk.properties.TenantImplementationProperties;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.mifos.processor.bulk.utility.Headers;
import org.mifos.processor.bulk.zeebe.ZeebeProcessStarter;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-552 review: when the workflow couldn't be started, pollingOutput overwrote the 500 with a 202 and a polling path
 * for a batch that doesn't exist. It leaves the error now.
 */
class WorkflowNotStartedTest {

    private final BatchIntake intake = new BatchIntake();

    @Test
    void aBatchWhoseWorkflowDidntStartKeepsIts500() {
        CamelApiResponse response = intake.pollingOutput("b1", new CamelApiResponse("{\"errorCode\":500}", 500));

        assertThat(response.getStatus()).isEqualTo(500);
        assertThat(response.getBody()).isEqualTo("{\"errorCode\":500}");
    }

    @Test
    void aFailingStartIsAnsweredWith500() {
        TenantImplementationProperties tenants = new TenantImplementationProperties();
        tenants.setTenants(List.of());
        ZeebeProcessStarter zeebe = mock(ZeebeProcessStarter.class);
        when(zeebe.startZeebeWorkflow(any(), any(), any())).thenThrow(new IllegalStateException("no broker"));
        ReflectionTestUtils.setField(intake, "tenantFlows", tenants);
        ReflectionTestUtils.setField(intake, "zeebe", zeebe);

        CamelApiResponse response = intake.pollingOutput("b1", intake.startWorkflow(greenbank, "b1", Map.of()));

        assertThat(response.getStatus()).isEqualTo(500);
        assertThat(response.getBody()).contains("Unable to start zeebe workflow");
    }

    @Test
    void aTenantWithoutFlowsIsNotReportedAsAZeebeError() {
        TenantImplementation tenant = new TenantImplementation();
        tenant.setId("greenbank");
        TenantImplementationProperties tenants = new TenantImplementationProperties();
        tenants.setTenants(List.of(tenant));
        ReflectionTestUtils.setField(intake, "tenantFlows", tenants);

        assertThatThrownBy(() -> intake.startWorkflow(greenbank, "b1", Map.of())).isInstanceOf(NullPointerException.class);
    }

    private final Headers greenbank = new Headers.HeaderBuilder().addHeader("Platform-TenantId", "greenbank").build();

    @Test
    void aStartedBatchGetsItsPollingPath() {
        ReflectionTestUtils.setField(intake, "pollingApi", new PollingApiProperties("/batch/Summary/", "120"));

        CamelApiResponse response = intake.pollingOutput("b1", null);

        assertThat(response.getStatus()).isEqualTo(202);
        assertThat(response.getBody()).contains("b1");
    }
}
