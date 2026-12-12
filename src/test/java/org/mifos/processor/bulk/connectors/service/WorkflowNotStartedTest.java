package org.mifos.processor.bulk.connectors.service;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;

/**
 * PHEE-552 review: when the workflow couldn't be started, pollingOutput overwrote the 500 with a 202 and a polling path for
 * a batch that doesn't exist. It leaves the error now.
 */
class WorkflowNotStartedTest {

    private final ProcessorStartRouteService service = new ProcessorStartRouteService();

    @Test
    void aBatchWhoseWorkflowDidntStartKeepsIts500() {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty(ProcessorStartRouteService.WORKFLOW_NOT_STARTED, true);
        exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 500);
        exchange.getIn().setBody("{\"errorCode\":500}");

        service.pollingOutput(exchange);

        assertThat(exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE)).isEqualTo(500);
        assertThat(exchange.getIn().getBody(String.class)).isEqualTo("{\"errorCode\":500}");
    }

    @Test
    void aStartedBatchGetsItsPollingPath() {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty("batchId", "b1");

        service.pollingOutput(exchange);

        assertThat(exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE)).isEqualTo(202);
        assertThat(exchange.getIn().getBody(String.class)).contains("b1");
    }
}
