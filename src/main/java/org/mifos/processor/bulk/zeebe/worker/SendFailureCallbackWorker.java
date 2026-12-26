package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_INFORMATION;

import com.fasterxml.jackson.core.JsonProcessingException;
import java.util.Map;
import org.mifos.processor.bulk.callback.ClientCallbacks;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Tells the client that its batch failed (PHEE-512): a batch that failed before its transfers (party lookup, ordering,
 * splitting, ...) ended without any callback. One attempt; the job always completes, so a failure to notify never holds
 * the failed batch's flow.
 */
@Component
public class SendFailureCallbackWorker extends BaseWorker {

    @Autowired
    private ClientCallbacks callbacks;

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
        newWorker(Worker.SEND_FAILURE_CALLBACK,
                step(this::run, vars -> Map.of("failureCallbackSent", false, "failureCallbackError", vars.get(ERROR_INFORMATION))));
    }

    Map<String, Object> run(Map<String, Object> variables) throws JsonProcessingException {
        ClientCallbacks.Result sent = callbacks.send(variables, failureMessage(variables.get(ERROR_CODE)));
        if (sent.delivered()) {
            return Map.of("failureCallbackSent", true);
        }
        logger.warn("Failed batch {}: its callback wasn't delivered: {}", variables.get(BATCH_ID), sent.problem());
        return Map.of("failureCallbackSent", false, "failureCallbackError", sent.problem());
    }
}
