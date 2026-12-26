package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.camel.config.CamelProperties.CALLBACK_RESPONSE_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_SUCCESS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_RATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_THRESHOLD;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MAX_CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MAX_STATUS_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PHASES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.RETRY;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.mifos.connector.common.worker.CannotRetryException;
import org.mifos.processor.bulk.callback.ClientCallbacks;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Tells the client when the batch reaches a phase, its threshold or the last status check. A callback that fails
 * completes the job: the workflow counts, and runs the job again.
 */
@Component
public class SendCallbackWorker extends BaseWorker {

    @Autowired
    private ClientCallbacks callbacks;

    @Override
    public void setup() {
        newWorker(Worker.SEND_CALLBACK, step(this::run, null));
    }

    Map<String, Object> run(Map<String, Object> variables) throws JsonProcessingException {
        int maxStatusRetry = intVariable(variables, MAX_STATUS_RETRY, null);
        int threshold = intVariable(variables, COMPLETION_THRESHOLD, null);
        // same defaults as AggregateWorker, which sets both
        int rate = intVariable(variables, COMPLETION_RATE, 0);
        int statusRetry = intVariable(variables, RETRY, 0);
        int earlier = intVariable(variables, CALLBACK_RETRY, 0);
        List<?> phases = variables.get(PHASES) instanceof List<?> list ? list : List.of();
        List<?> phasesLeft = phases.stream().filter(phase -> Integer.parseInt(phase.toString()) > rate).toList();

        Map<String, Object> result = new HashMap<>();
        result.put(PHASES, phasesLeft);
        if (statusRetry < maxStatusRetry && rate < threshold && phasesLeft.size() == phases.size()) {
            return succeeded(result, 200, earlier);
        }
        if (ClientCallbacks.noCallbackAsked(variables.get(CALLBACK))) {
            // a batch handed off by connector-bulk, which polls for its results (PHEE-486)
            logger.info("Batch {} has no callback URL: no callback sent", variables.get(BATCH_ID));
            return succeeded(result, 200, 1);
        }
        int max = intVariable(variables, MAX_CALLBACK_RETRY, null);

        ClientCallbacks.Result sent = callbacks.send(variables, "The Batch Aggregation API was complete with : " + rate);

        if (sent.delivered()) {
            return succeeded(result, sent.status(), 1);
        }
        logger.warn("Batch {}: {}", variables.get(BATCH_ID), sent.problem());
        if (sent.refused()) {
            result.put(CALLBACK_RETRY, max);
        } else if (earlier >= max) {
            result.put(CALLBACK_RETRY, earlier);
        } else {
            result.put(CALLBACK_RETRY, earlier + 1);
            result.remove(PHASES); // the next try is for the same phases
        }
        // 0 without an HTTP answer: the workflow compares it, and a null one is an incident (PHEE-486)
        result.put(CALLBACK_RESPONSE_CODE, sent.status());
        result.put(ERROR_CODE, sent.status() == 0 ? null : sent.status());
        result.put(ERROR_DESCRIPTION, sent.problem());
        return result;
    }

    private static Map<String, Object> succeeded(Map<String, Object> result, int responseCode, int callbackRetry) {
        result.put(CALLBACK_SUCCESS, true);
        result.put(CALLBACK_RESPONSE_CODE, responseCode);
        result.put(CALLBACK_RETRY, callbackRetry);
        return result;
    }

    /**
     * Reads a numeric job variable. Accepts integers and decimals. Stops the workflow, naming the variable, if it is
     * missing (and has no default) or not a number.
     */
    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // the text says it all
    static int intVariable(Map<String, Object> variables, String name, Integer defaultValue) {
        Object value = variables.get(name);
        if (value == null) {
            if (defaultValue != null) {
                return defaultValue;
            }
            throw new CannotRetryException("Missing job variable " + name);
        }
        try {
            return new BigDecimal(value.toString().trim()).intValue();
        } catch (NumberFormatException e) {
            throw new CannotRetryException("Job variable " + name + " is not a number: " + value);
        }
    }
}
