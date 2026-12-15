package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.processor.bulk.camel.config.CamelProperties.CACHED_TRANSACTION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SERVER_FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_ATTEMPT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REQUEST_ID;
import static org.mifos.processor.bulk.zeebe.worker.Worker.BATCH_ACCOUNT_LOOKUP;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import java.util.Map;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.support.DefaultExchange;
import org.mifos.processor.bulk.camel.routes.RouteId;
import org.mifos.processor.bulk.properties.BulkProcessorProperties;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class BatchAccountLookupWorker extends BaseWorker {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private ProducerTemplate producerTemplate;
    @Autowired
    private CamelContext camelContext;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private IdentityAccountMapperProperties identityAccountMapperProperties;
    private String bulkURL;

    @Override
    public void setup() {

        newWorker(BATCH_ACCOUNT_LOOKUP, ((client, job) -> {
            logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
            Map<String, Object> variables = job.getVariablesAsMap();
            Exchange exchange = new DefaultExchange(camelContext);
            String filename = (String) variables.get(FILE_NAME);
            Object registeringInstituteIdObj = variables.get(REGISTERING_INSTITUTE_ID);
            String registeringInstituteId = registeringInstituteIdObj != null ? registeringInstituteIdObj.toString() : null;
            logger.info("registeringInstituteId in worker {}", registeringInstituteId);
            variables.put(CACHED_TRANSACTION_ID, job.getKey());
            // counted here, so a retry after ACCOUNT_VALIDATION_UNAVAILABLE knows which attempt failed (PHEE-505)
            variables.put(BATCH_ACCOUNT_LOOKUP_ATTEMPT, nextAttempt(variables.get(BATCH_ACCOUNT_LOOKUP_ATTEMPT)));
            exchange.setProperty(HEADER_REGISTERING_INSTITUTE_ID, registeringInstituteId);
            exchange.setProperty(SERVER_FILE_NAME, filename);
            exchange.setProperty(REQUEST_ID, job.getKey());
            exchange.setProperty(CALLBACK,
                    identityAccountMapperProperties.hostname() + identityAccountMapperProperties.batchAccountLookupCallback());

            try {
                logger.info("=== BATCH ACCOUNT LOOKUP WORKER DEBUG ===");
                logger.info("Sending to ACCOUNT_LOOKUP route with registeringInstituteId: {}", registeringInstituteId);
                logger.info("Filename: {}", filename);
                logger.info("Callback URL: {}",
                        identityAccountMapperProperties.hostname() + identityAccountMapperProperties.batchAccountLookupCallback());
                sendToCamelRoute(RouteId.ACCOUNT_LOOKUP, exchange);
                if (exchange.getException() != null) {
                    logger.error("Batch account lookup route failed: {}", exchange.getException().getClass().getName(),
                            exchange.getException());
                }
                recordOutcome(variables, exchange.getException());
            } catch (Exception e) {
                logger.error("Exception calling ACCOUNT_LOOKUP route: {}", e.getClass().getName(), e);
                recordOutcome(variables, e);
            }
            client.newCompleteCommand(job.getKey()).variables(variables).send();
        }));
    }

    /** The attempt this job makes: 1 the first time, one more than the last attempt on a retry. */
    static int nextAttempt(Object lastAttempt) {
        return lastAttempt instanceof Number number ? number.intValue() + 1 : 1;
    }

    /**
     * The BPMN's gateway after this task reads partyLookupFailed: true goes straight to "Party Lookup Failed" instead
     * of waiting for a callback that won't come, so it's set either way (PHEE-511). A failure also says why, in
     * errorCode and errorDescription, which Operate shows.
     */
    static void recordOutcome(Map<String, Object> variables, Exception failure) {
        if (failure == null) {
            variables.put(PARTY_LOOKUP_FAILED, false);
            return;
        }
        variables.put(PARTY_LOOKUP_FAILED, true);
        variables.put(ERROR_CODE, "BATCH_ACCOUNT_LOOKUP_FAILED");
        variables.put(ERROR_DESCRIPTION, "The batch account lookup could not be started: " + failure.getClass().getSimpleName()
                + (failure.getMessage() == null ? "" : ": " + failure.getMessage()));
    }

    /**
     * From {@link BulkProcessorProperties} (PHEE-547: these were {@code @Value} fields). Named after the class,
     * so a subclass's can't override it.
     */
    @Autowired
    void useBulkProcessorPropertiesForBatchAccountLookupWorker(BulkProcessorProperties bulkProcessor) {
        this.bulkURL = bulkProcessor.hostname();
    }
}
