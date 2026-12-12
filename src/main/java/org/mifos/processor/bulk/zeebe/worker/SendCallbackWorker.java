package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.processor.bulk.camel.config.CamelProperties.CALLBACK_RESPONSE_CODE;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_FIGURES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_SUCCESS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_RATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_THRESHOLD;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MAX_CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MAX_STATUS_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PHASES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PHASE_COUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.RETRY;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.support.DefaultExchange;
import org.mifos.processor.bulk.camel.routes.RouteId;
import org.springframework.stereotype.Component;

@Component
public class SendCallbackWorker extends BaseWorker {

    @Override
    public void setup() {
        newWorker(Worker.SEND_CALLBACK, (client, job) -> {
            logger.debug("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
            Map<String, Object> variables = job.getVariablesAsMap();

            Exchange exchange = new DefaultExchange(camelContext);
            exchange.setProperty(MAX_CALLBACK_RETRY, variables.get(MAX_CALLBACK_RETRY));
            exchange.setProperty(CALLBACK_RETRY, variables.getOrDefault(CALLBACK_RETRY, 0));
            exchange.setProperty(CALLBACK, variables.get(CALLBACK));
            exchange.setProperty(COMPLETION_RATE, variables.get(COMPLETION_RATE));
            exchange.setProperty(PHASES, variables.get(PHASES));
            exchange.setProperty(PHASE_COUNT, variables.get(PHASE_COUNT));
            exchange.setProperty(BATCH_ID, variables.get(BATCH_ID));
            exchange.setProperty(CLIENT_CORRELATION_ID, variables.get(CLIENT_CORRELATION_ID));
            exchange.setProperty(REJECTED_PAYEES, variables.get(REJECTED_PAYEES));
            exchange.setProperty(BATCH_FIGURES, variables.get(BATCH_FIGURES));
            exchange.setProperty(REGISTERING_INSTITUTE_ID, variables.get(REGISTERING_INSTITUTE_ID));
            int maxRetry;
            int completionRate;
            int completionThreshold;
            int statusRetry;
            try {
                maxRetry = intVariable(variables, MAX_STATUS_RETRY, null);
                completionThreshold = intVariable(variables, COMPLETION_THRESHOLD, null);
                // same defaults as AggregateWorker, which sets both
                completionRate = intVariable(variables, COMPLETION_RATE, 0);
                statusRetry = intVariable(variables, RETRY, 0);
            } catch (IllegalArgumentException e) {
                logger.error("Cannot send batch callback for job {}: {}", job.getKey(), e.getMessage());
                client.newFailCommand(job.getKey()).retries(0).errorMessage(e.getMessage()).send();
                return;
            }
            @SuppressWarnings("unchecked")
            List<Object> phaseList = (List<Object>) variables.get(PHASES);
            boolean phaseReached = phaseList != null && phaseList.stream().anyMatch(p -> Integer.parseInt(p.toString()) <= completionRate);
            if (statusRetry >= maxRetry || completionRate >= completionThreshold || phaseReached) {
                sendToCamelRoute(RouteId.SEND_CALLBACK, exchange);
                if (routeFailed(exchange, null) && exchange.getProperty(ERROR_DESCRIPTION) == null) {
                    exchange.setProperty(ERROR_DESCRIPTION, exchange.getException().getMessage());
                }
            } else {
                // No callback needed yet - eliminate any phases already passed and signal success
                if (phaseList != null) {
                    final int rate = completionRate;
                    phaseList.removeIf(p -> Integer.parseInt(p.toString()) <= rate);
                    exchange.setProperty(PHASES, phaseList);
                }
                exchange.setProperty(CALLBACK_RESPONSE_CODE, 200);
                exchange.setProperty(CALLBACK_SUCCESS, true);
            }
            Boolean callbackSuccess = exchange.getProperty(CALLBACK_SUCCESS, Boolean.class);
            if (callbackSuccess == null || !callbackSuccess) {
                variables.put(ERROR_CODE, exchange.getProperty(ERROR_CODE));
                variables.put(ERROR_DESCRIPTION, exchange.getProperty(ERROR_DESCRIPTION));
                logger.info("Error: {}, {}", variables.get(ERROR_CODE), variables.get(ERROR_DESCRIPTION));
            } else {
                variables.put(CALLBACK_SUCCESS, true);
            }

            Object callbackRetry = exchange.getProperty(CALLBACK_RETRY);
            if (callbackRetry != null) {
                variables.put(CALLBACK_RETRY, callbackRetry);
            }
            Object responseCode = responseCodeFor(exchange.getProperty(CALLBACK_RESPONSE_CODE), callbackSuccess);
            if (responseCode != null) {
                variables.put(CALLBACK_RESPONSE_CODE, responseCode);
            }
            Object phaseCount = exchange.getProperty(PHASE_COUNT);
            if (phaseCount != null) {
                variables.put(PHASE_COUNT, phaseCount);
            }
            Object phases = exchange.getProperty(PHASES);
            if (phases != null) {
                variables.put(PHASES, phases);
            }

            logger.debug("Retry: {} and Response Code {}", exchange.getProperty(CALLBACK_RETRY),
                    exchange.getProperty(CALLBACK_RESPONSE_CODE));
            client.newCompleteCommand(job.getKey()).variables(variables).send();
        });
    }

    /** What a callback that got no HTTP answer records as its response code: none was given. */
    static final int NO_HTTP_ANSWER = 0;

    /**
     * The response code for the BPMN's gateway after the callback, which compares it and raises an incident on a null
     * one: the target's answer; {@link #NO_HTTP_ANSWER} for a failed callback that got none (a URL that can't be used,
     * a target that can't be reached), so the failure takes the retry-exhausted path (PHEE-486). A success without one
     * leaves it unset, as before.
     */
    static Object responseCodeFor(Object answered, Object callbackSuccess) {
        if (answered != null) {
            return answered;
        }
        return Boolean.TRUE.equals(callbackSuccess) ? null : NO_HTTP_ANSWER;
    }

    /**
     * Reads a numeric job variable. Accepts integers and decimals ("50.0", as BatchStatusWorker sets completionRate).
     * Throws IllegalArgumentException naming the variable if it is missing (and has no default) or not a number.
     */
    static int intVariable(Map<String, Object> variables, String name, Integer defaultValue) {
        Object value = variables.get(name);
        if (value == null) {
            if (defaultValue != null) {
                return defaultValue;
            }
            throw new IllegalArgumentException("Missing job variable " + name);
        }
        try {
            return new BigDecimal(value.toString().trim()).intValue();
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Job variable " + name + " is not a number: " + value, e);
        }
    }

}
