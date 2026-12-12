package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;

/** PHEE-486: channel keys a handed-off row by its programme batch, so a hand-off started twice doesn't pay it twice. */
class InitSubBatchProgramBatchHeaderTest {

    @Test
    void aHandedOffRowGoesToChannelWithItsProgrammeBatch() {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty("programBatchId", "programme-1");

        InitSubBatchRoute.setProgramBatchHeader(exchange);

        assertThat(exchange.getIn().getHeader("X-Program-Batch-ID")).isEqualTo("programme-1");
    }

    @Test
    void anyOtherRowGoesWithoutOne() {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.getIn().setHeader("X-Program-Batch-ID", "left-over");

        InitSubBatchRoute.setProgramBatchHeader(exchange);

        assertThat(exchange.getIn().getHeaders()).doesNotContainKey("X-Program-Batch-ID");
    }
}
