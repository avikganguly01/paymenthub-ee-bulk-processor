package org.mifos.processor.bulk.camel.routes;

import static org.mifos.processor.bulk.camel.config.CamelProperties.BATCH_STATUS_FAILED;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PLATFORM_TENANT_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.OPS_APP_ACCESS_TOKEN;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_FIGURES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_RATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;

import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.ProducerTemplate;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.schema.BatchDTO;
import org.mifos.processor.bulk.schema.BatchFigures;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class BatchAggregateRoute extends BaseRouteBuilder {

    private int completionThreshold;
    @Autowired
    private ProducerTemplate producerTemplate;

    @Override
    public void configure() throws Exception {

        /**
         * Base route for kicking off ordering logic. Performs below tasks. 1. Downloads the csv form cloud. 2. Builds
         * the [Transaction] array using [direct:get-transaction-array] route. 3. Format the data based on the
         * configuration provided in application.yaml. @see [Standard.java] 4. Update file with the updated data. 5.
         * Uploads the updated file in cloud.
         */
        from(RouteId.BATCH_AGGREGATE.getValue()).id(RouteId.BATCH_AGGREGATE.getValue())
                .log("Starting route " + RouteId.BATCH_AGGREGATE.name()).to("direct:get-access-token").choice()
                .when(exchange -> exchange.getProperty(OPS_APP_ACCESS_TOKEN, String.class) != null)
                .log(LoggingLevel.INFO, "Got access token, moving on to API call").to("direct:batch-aggregate-api-call")
                .to("direct:batch-aggregate-response-handler").otherwise().log(LoggingLevel.ERROR, "Authentication failed.")
                .process(exchange -> failed(exchange, exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE),
                        "Could not get an access token"))
                .endChoice();

        getBaseExternalApiRequestRouteDefinition("batch-aggregate-api-call", HttpRequestMethod.GET)
                // .setHeader(Exchange.REST_HTTP_QUERY, simple("batchId=${exchangeProperty." + BATCH_ID + "}"))
                .setHeader("Authorization", simple("Bearer ${exchangeProperty." + OPS_APP_ACCESS_TOKEN + "}"))
                // the headers carry the bearer token: they're not logged (PHEE-515)
                .setHeader(HEADER_PLATFORM_TENANT_ID, simple("${exchangeProperty." + TENANT_ID + "}"))
                .toD(operationsAppProperties.batchAggregateUrl() + "${exchangeProperty." + BATCH_ID
                        + "}?bridgeEndpoint=true&throwExceptionOnFailure=false")
                .log(LoggingLevel.INFO, "Actual dynamic endpoint called: ${header.CamelToEndpoint}")
                .log(LoggingLevel.INFO, "Batch aggregate API response: \n\n ${body}")
                .log(LoggingLevel.INFO, "Aggregate Response body: ${body}");

        // camel-http threw on a non-2xx, so the "unsuccessful" branch never ran: a BFF 401 or 500 became an NPE in
        // AggregateWorker and an incident. Every answer is handled here now (PHEE-507).
        from("direct:batch-aggregate-response-handler").id("direct:batch-aggregate-response-handler")
                .log("Starting route direct:batch-aggregate-response-handler").process(exchange -> handle(exchange,
                        exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE, Integer.class), exchange.getIn().getBody(String.class)));
    }

    /**
     * 200: the completion rate from the summary. 404: the batch isn't in the operations database yet, so the rate is 0
     * and the aggregate is retried. Anything else, or a summary without a total, fails the batch status with the code.
     */
    void handle(Exchange exchange, Integer status, String body) throws com.fasterxml.jackson.core.JsonProcessingException {
        if (status != null && status == 200) {
            BatchDTO summary = objectMapper.readValue(body, BatchDTO.class);
            Long total = summary.getTotal();
            Long successful = summary.getSuccessful();
            if (total == null || successful == null) {
                failed(exchange, status, "The batch summary has no total or successful count");
                return;
            }
            int percentage = total == 0 ? 0 : (int) ((double) successful / total * 100);
            if (percentage >= completionThreshold) {
                logger.info("Batch success threshold reached. Expected rate: {}, Actual Rate: {}", completionThreshold, percentage);
            }
            exchange.setProperty(COMPLETION_RATE, percentage);
            exchange.setProperty(BATCH_FIGURES, BatchFigures.of(summary));
        } else if (status != null && status == 404) {
            logger.info("Batch {} has no summary yet", exchange.getProperty(BATCH_ID));
            exchange.setProperty(COMPLETION_RATE, 0);
        } else {
            logger.error("Batch aggregate request answered {}", status);
            failed(exchange, status, body);
        }
    }

    private static void failed(Exchange exchange, Object status, String description) {
        exchange.setProperty(BATCH_STATUS_FAILED, true);
        exchange.setProperty(ERROR_CODE, status == null ? null : status.toString());
        exchange.setProperty(ERROR_DESCRIPTION, description);
    }

    /** Settings from {@link BatchFlowProperties} (PHEE-547: these were {@code @Value} fields). */
    @Autowired
    void useBatchFlowProperties(BatchFlowProperties config) {
        this.completionThreshold = config.completionThresholdCheck().completionThreshold();
    }
}
