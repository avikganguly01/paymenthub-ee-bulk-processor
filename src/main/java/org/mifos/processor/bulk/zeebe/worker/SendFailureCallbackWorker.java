package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_FIGURES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_SUCCESS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;

import java.util.HashMap;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.support.DefaultExchange;
import org.mifos.processor.bulk.camel.routes.RouteId;
import org.mifos.processor.bulk.camel.routes.SendCallbackRoute;
import org.springframework.stereotype.Component;

/**
 * Tells the client that its batch failed (PHEE-512): a batch that failed before its transfers (party lookup, ordering,
 * splitting, ...) ended without any callback. One attempt; the job always completes, so a failure to notify never holds
 * the failed batch's flow.
 */
@Component
public class SendFailureCallbackWorker extends BaseWorker {

    /**
     * The batch failure codes the flow sets, with what the client is told for each. The client gets only these: the
     * flow's errorDescription can hold internal detail (an exception's host and port), and errorCode is also written by
     * other steps (a progress callback's HTTP status), so an unknown code isn't a reason for this failure.
     */
    static final Map<String, String> CLIENT_REASONS = Map.of("BATCH_ACCOUNT_LOOKUP_FAILED", "the payees' accounts could not be looked up");

    /** The message the client gets: "The batch failed", with the reason when the flow's code is a known one. */
    static String failureMessage(Object errorCode) {
        String reason = errorCode == null ? null : CLIENT_REASONS.get(String.valueOf(errorCode));
        return reason == null ? "The batch failed" : "The batch failed: " + errorCode + " (" + reason + ")";
    }

    @Override
    public void setup() {
        newWorker(Worker.SEND_FAILURE_CALLBACK, (client, job) -> {
            Map<String, Object> variables = job.getVariablesAsMap();
            Exchange exchange = new DefaultExchange(camelContext);
            exchange.setProperty(CALLBACK, variables.get(CALLBACK));
            exchange.setProperty(BATCH_ID, variables.get(BATCH_ID));
            exchange.setProperty(CLIENT_CORRELATION_ID, variables.get(CLIENT_CORRELATION_ID));
            exchange.setProperty(REJECTED_PAYEES, variables.get(REJECTED_PAYEES));
            exchange.setProperty(BATCH_FIGURES, variables.get(BATCH_FIGURES));
            exchange.setProperty(REGISTERING_INSTITUTE_ID, variables.get(REGISTERING_INSTITUTE_ID));
            exchange.setProperty(SendCallbackRoute.FAILURE_MESSAGE, failureMessage(variables.get(ERROR_CODE)));
            sendToCamelRoute(RouteId.SEND_FAILURE_CALLBACK, exchange);

            Map<String, Object> result = new HashMap<>();
            boolean delivered = Boolean.TRUE.equals(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class))
                    && exchange.getException() == null;
            result.put("failureCallbackSent", delivered);
            if (!delivered) {
                Object reason = exchange.getProperty(ERROR_DESCRIPTION) != null ? exchange.getProperty(ERROR_DESCRIPTION)
                        : exchange.getException() == null ? null : exchange.getException().getClass().getSimpleName();
                result.put("failureCallbackError", String.valueOf(reason));
                if (variables.get(CALLBACK) == null) {
                    logger.info("Failed batch {} has no callback URL: no failure callback", variables.get(BATCH_ID));
                } else {
                    logger.warn("Failed batch {}: its callback wasn't delivered: {}", variables.get(BATCH_ID), reason);
                }
            }
            client.newCompleteCommand(job.getKey()).variables(result).send();
        });
    }
}
