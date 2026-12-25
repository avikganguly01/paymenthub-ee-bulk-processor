package org.mifos.processor.bulk.intake;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.properties.PollingApiProperties;
import org.mifos.processor.bulk.schema.CamelApiResponse;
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
    void aStartedBatchGetsItsPollingPath() {
        ReflectionTestUtils.setField(intake, "pollingApi", new PollingApiProperties("/batch/Summary/", "120"));

        CamelApiResponse response = intake.pollingOutput("b1", null);

        assertThat(response.getStatus()).isEqualTo(202);
        assertThat(response.getBody()).contains("b1");
    }
}
