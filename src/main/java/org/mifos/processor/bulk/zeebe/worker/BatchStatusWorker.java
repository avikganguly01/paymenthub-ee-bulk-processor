package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.JobVariables.requiredText;
import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_RATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.processor.bulk.zeebe.worker.SendCallbackWorker.intVariable;

import java.util.HashMap;
import java.util.Map;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.operations.OperationsClient;
import org.mifos.processor.bulk.schema.BatchDTO;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientResponseException;

/**
 * The batchStatus task, which the bulk BPMN runs instead of batchAggregate when {@code config.batchAggregate.enable} is
 * false: the completion rate from the bff's batch summary. A failure completes the job with the rate as it was: the
 * workflow asks again after a timer, and counts.
 */
@Component
public class BatchStatusWorker extends BaseWorker {

    @Autowired
    private OperationsClient operations;

    @Override
    public void setup() {
        newWorker(Worker.BATCH_STATUS, step(this::run, null));
    }

    Map<String, Object> run(Map<String, Object> variables) {
        String batchId = requiredText(variables, BATCH_ID);
        Map<String, Object> result = new HashMap<>();
        result.put(RETRY, intVariable(variables, RETRY, 0) + 1);
        result.put(COMPLETION_RATE, intVariable(variables, COMPLETION_RATE, 0));
        try {
            result.put(COMPLETION_RATE, (int) successPercentage(operations.summary(requiredText(variables, TENANT_ID), batchId)));
        } catch (RestClientResponseException e) {
            failed(result, batchId, String.valueOf(e.getStatusCode().value()), e);
        } catch (TryAgainException e) {
            failed(result, batchId, null, e);
        }
        return result;
    }

    private void failed(Map<String, Object> result, String batchId, String code, RuntimeException failure) {
        logger.error("Batch status check for {} failed: {}", batchId, failure.getMessage());
        result.put(ERROR_CODE, code);
        result.put(ERROR_DESCRIPTION, "The batch status check failed: " + failure.getMessage());
    }

    /** A summary without a total or a successful count is 0%, as an empty batch is. */
    static float successPercentage(BatchDTO batchDTO) {
        if (batchDTO == null || batchDTO.getTotal() == null || batchDTO.getTotal() == 0 || batchDTO.getSuccessful() == null) {
            return 0;
        }
        return ((float) batchDTO.getSuccessful() / batchDTO.getTotal()) * 100;
    }
}
