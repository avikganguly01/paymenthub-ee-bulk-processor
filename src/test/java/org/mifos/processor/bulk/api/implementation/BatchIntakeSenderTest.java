package org.mifos.processor.bulk.api.implementation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.io.IOException;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.mifos.processor.bulk.utility.Headers;

/**
 * PHEE-552 review: a step that failed after the file checks had set 200 left that 200 for a batch that never started. The
 * intake now answers 500 for any failure, and still turns a Zeebe ClientStatusException into the 412 path.
 */
class BatchIntakeSenderTest {

    private CamelContext camel;

    @AfterEach
    void stop() {
        camel.stop();
    }

    @Test
    void theRoutesStatusAndBodyAreTheAnswer() throws Exception {
        CamelApiResponse response = senderWith(e -> {
            e.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 202);
            e.getIn().setBody("{\"PollingPath\":\"/batch/Summary/b1\"}");
        }).send(headers());

        assertThat(response.getStatus()).isEqualTo(202);
        assertThat(response.getBody()).contains("/batch/Summary/b1");
    }

    @Test
    void aFailureAfterTheFileChecksSet200Is500() throws Exception {
        CamelApiResponse response = senderWith(e -> {
            e.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 200);
            throw new IOException("unreadable file");
        }).send(headers());

        assertThat(response.getStatus()).isEqualTo(500);
        assertThat(response.getBody()).contains("Batch not started");
    }

    @Test
    void noStatusAtAllIs500() throws Exception {
        assertThat(senderWith(e -> e.getIn().setBody("?")).send(headers()).getStatus()).isEqualTo(500);
    }

    @Test
    void aZeebeClientStatusExceptionIsRethrown() throws Exception {
        BatchIntakeSender sender = senderWith(e -> {
            throw new ClientStatusException(Status.NOT_FOUND, null);
        });

        assertThatThrownBy(() -> sender.send(headers())).isInstanceOf(ClientStatusException.class);
    }

    private BatchIntakeSender senderWith(org.apache.camel.Processor step) throws Exception {
        camel = new DefaultCamelContext();
        camel.addRoutes(new RouteBuilder() {

            @Override
            public void configure() {
                from("direct:post-batch-transactions").process(step);
            }
        });
        camel.start();
        return new BatchIntakeSender(camel.createProducerTemplate());
    }

    private static Headers headers() {
        return new Headers.HeaderBuilder().addHeader("Platform-TenantId", "greenbank").build();
    }
}
