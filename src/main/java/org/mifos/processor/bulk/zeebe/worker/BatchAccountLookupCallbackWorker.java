package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.processor.bulk.camel.config.CamelProperties.SERVER_FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_ATTEMPT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_RETRY_DELAY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;
import static org.mifos.processor.bulk.zeebe.worker.Worker.BATCH_ACCOUNT_LOOKUP_CALLBACK;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import java.time.Duration;
import java.util.Map;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.support.DefaultExchange;
import org.mifos.processor.bulk.camel.routes.RouteId;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class BatchAccountLookupCallbackWorker extends BaseWorker {

    @Autowired
    private ZeebeClient zeebeClient;
    @Autowired
    private CamelContext camelContext;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private IdentityAccountMapperProperties identityAccountMapperProperties;

    private static final Logger LOG = LoggerFactory.getLogger(BatchAccountLookupCallbackWorker.class);

    /** account-mapper's errorCode for a lookup whose account check couldn't reach the AMS. */
    static final String ACCOUNT_VALIDATION_UNAVAILABLE = "ACCOUNT_VALIDATION_UNAVAILABLE";

    @Override
    public void setup() {
        logger.info("## generating " + BATCH_ACCOUNT_LOOKUP_CALLBACK + "zeebe worker");
        newWorker(BATCH_ACCOUNT_LOOKUP_CALLBACK, ((client, job) -> {
            Map<String, Object> variables = job.getVariablesAsMap();
            Exchange exchange = new DefaultExchange(camelContext);
            String filename = (String) variables.get(FILE_NAME);
            String batchAccountLookupCallback = (String) variables.get("batchAccountLookupCallback");
            variables.put(PARTY_LOOKUP_FAILED, false);
            variables.put(BATCH_ACCOUNT_LOOKUP_RETRY, false);
            String errorCode = errorCodeOf(objectMapper, batchAccountLookupCallback);
            if (errorCode != null) {
                // the lookup failed as a whole: its empty list says nothing about the payees, so it isn't read as "none
                // found" (which reported every payee to the source as not found); retried or the batch fails (PHEE-505)
                recordLookupFailure(variables, errorCode, variables.get(BATCH_ACCOUNT_LOOKUP_ATTEMPT),
                        identityAccountMapperProperties.batchLookupMaxAttempts(), identityAccountMapperProperties.batchLookupRetryDelay());
                variables.remove(REJECTED_PAYEES);
                client.newCompleteCommand(job.getKey()).variables(variables).send();
                return;
            }
            variables.put("batchAccountLookup", true);
            exchange.setProperty(SERVER_FILE_NAME, filename);
            exchange.setProperty("batchAccountLookupCallback", batchAccountLookupCallback);
            // merged with the lookup's own rejections, not replaced by them (PHEE-490)
            exchange.setProperty(REJECTED_PAYEES, variables.get(REJECTED_PAYEES));
            exchange.setProperty("workflowInstanceKey", job.getProcessInstanceKey());
            sendToCamelRoute(RouteId.ACCOUNT_LOOKUP_CALLBACK, exchange);
            if (routeFailed(exchange, null)) {
                variables.put(PARTY_LOOKUP_FAILED, true);
            }
            // the route set the merged list; the job's copy is the intake's alone and would overwrite it (PHEE-490)
            variables.remove(REJECTED_PAYEES);
            client.newCompleteCommand(job.getKey()).variables(variables).send();
        }));
    }

    /**
     * The callback's errorCode, set by account-mapper when the lookup failed as a whole, or null if it has none or
     * can't be read (the route then reports it as before).
     */
    static String errorCodeOf(ObjectMapper objectMapper, String batchAccountLookupCallback) {
        if (batchAccountLookupCallback == null) {
            return null;
        }
        // read from the tree, not the DTO: account-mapper writes requestID, which a strict mapper would refuse,
        // hiding the error
        try {
            JsonNode errorCode = objectMapper.readTree(batchAccountLookupCallback).get("errorCode");
            return errorCode == null || errorCode.isNull() ? null : errorCode.asText();
        } catch (JsonProcessingException e) {
            return null;
        }
    }

    /**
     * A lookup that failed as a whole. {@code ACCOUNT_VALIDATION_UNAVAILABLE} (the AMS couldn't be asked) is retried
     * until {@code maxAttempts} attempts have been made, each wait twice the one before; then, or for any other error,
     * the batch fails as {@code BATCH_ACCOUNT_LOOKUP_FAILED}, which the source is told as "the payees' accounts could
     * not be looked up". Nothing is paid and no payee is reported as not found.
     */
    static void recordLookupFailure(Map<String, Object> variables, String errorCode, Object attempt, int maxAttempts, Duration firstDelay) {
        int attempts = attempt instanceof Number number ? number.intValue() : 1;
        if (ACCOUNT_VALIDATION_UNAVAILABLE.equals(errorCode) && attempts < maxAttempts) {
            Duration delay = firstDelay.multipliedBy(1L << Math.min(attempts - 1, 20));
            LOG.warn("Batch account lookup attempt {} of {}: {}; trying again in {}", attempts, maxAttempts, errorCode, delay);
            variables.put(BATCH_ACCOUNT_LOOKUP_RETRY, true);
            variables.put(BATCH_ACCOUNT_LOOKUP_RETRY_DELAY, delay.toString());
            return;
        }
        LOG.error("Batch account lookup failed after {} attempt(s): {}", attempts, errorCode);
        variables.put(BATCH_ACCOUNT_LOOKUP_RETRY, false);
        variables.put(PARTY_LOOKUP_FAILED, true);
        variables.put(ERROR_CODE, "BATCH_ACCOUNT_LOOKUP_FAILED");
        variables.put(ERROR_DESCRIPTION,
                ACCOUNT_VALIDATION_UNAVAILABLE.equals(errorCode)
                        ? "The payees' accounts could not be checked: the account management system was unavailable for " + attempts
                                + " attempt(s)"
                        : "The batch account lookup failed: " + errorCode);
    }
}
