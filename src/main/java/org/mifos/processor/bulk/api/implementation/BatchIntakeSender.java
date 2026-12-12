package org.mifos.processor.bulk.api.implementation;

import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import lombok.extern.slf4j.Slf4j;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.json.JSONObject;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.mifos.processor.bulk.utility.Headers;
import org.mifos.processor.bulk.utility.SpringWrapperUtil;
import org.springframework.stereotype.Component;

/**
 * Starts a batch from a file already saved locally: the file, size, structure and row checks, then the batch itself
 * ({@code direct:post-batch-transactions}). Both upload endpoints go through it, so a file is checked the same way
 * whichever one it came in by (PHEE-552).
 */
@Slf4j
@Component
class BatchIntakeSender {

    private final ProducerTemplate producerTemplate;

    BatchIntakeSender(ProducerTemplate producerTemplate) {
        this.producerTemplate = producerTemplate;
    }

    CamelApiResponse send(Headers headers) {
        Exchange exchange = SpringWrapperUtil.getDefaultWrappedExchange(producerTemplate.getCamelContext(), headers);
        exchange = producerTemplate.send("direct:post-batch-transactions", exchange);
        Exception cause = exchange.getException() != null ? exchange.getException()
                : exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
        if (cause instanceof ClientStatusException) {
            throw new ClientStatusException(Status.FAILED_PRECONDITION, cause);
        }
        Integer statusCode = exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE, Integer.class);
        // a step that failed after the file checks had set 200 left that 200 (and a stale body) for a batch that
        // never started
        if (cause != null || statusCode == null) {
            log.error("Batch intake failed", cause);
            JSONObject error = new JSONObject();
            error.put("errorInformation", "Batch not started");
            error.put("errorDescription", "The batch could not be started; nothing was queued");
            error.put("errorCode", 500);
            return new CamelApiResponse(error.toString(), 500);
        }
        return new CamelApiResponse(exchange.getIn().getBody(String.class), statusCode);
    }
}
