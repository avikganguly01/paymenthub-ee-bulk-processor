package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.JobVariables.requiredText;
import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_FIGURES;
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
import org.mifos.processor.bulk.operations.OperationsClient.NoTokenException;
import org.mifos.processor.bulk.schema.BatchDTO;
import org.mifos.processor.bulk.schema.BatchFigures;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientResponseException;

/** A failure completes the job with the rate as it was: the workflow asks again after a timer, and counts. */
@Component
public class AggregateWorker extends BaseWorker {

    @Autowired
    private OperationsClient operations;

    @Override
    public void setup() {
        newWorker(Worker.BATCH_AGGREGATE, step(this::run, null));
    }

    Map<String, Object> run(Map<String, Object> variables) {
        String batchId = requiredText(variables, BATCH_ID);
        Map<String, Object> result = new HashMap<>();
        result.put(RETRY, intVariable(variables, RETRY, 0) + 1);
        result.put(COMPLETION_RATE, intVariable(variables, COMPLETION_RATE, 0));
        try {
            BatchDTO batch = operations.aggregate(requiredText(variables, TENANT_ID), batchId);
            if (batch == null) {
                logger.info("Batch {} has no summary yet", batchId);
                result.put(COMPLETION_RATE, 0);
            } else if (batch.getTotal() == null || batch.getSuccessful() == null) {
                failed(result, "200", "The batch summary has no total or successful count");
            } else {
                result.put(COMPLETION_RATE, batch.getTotal() == 0 ? 0 : (int) ((double) batch.getSuccessful() / batch.getTotal() * 100));
                result.put(BATCH_FIGURES, objectMapper.convertValue(BatchFigures.of(batch), Map.class));
            }
        } catch (NoTokenException e) {
            logger.error("Batch aggregate for {} failed: {}", batchId, e.getMessage());
            failed(result, String.valueOf(e.status()), "Could not get an access token");
        } catch (TryAgainException e) {
            logger.error("Batch aggregate for {} failed: {}", batchId, e.getMessage());
            failed(result, null, "The batch aggregate failed");
        } catch (RestClientResponseException e) {
            logger.error("Batch aggregate for {} failed: {}", batchId, e.getMessage());
            failed(result, String.valueOf(e.getStatusCode().value()), e.getResponseBodyAsString());
        }
        logger.info("Batch {}: {} percent completed after {} checks", batchId, result.get(COMPLETION_RATE), result.get(RETRY));
        return result;
    }

    private static void failed(Map<String, Object> result, String code, String description) {
        result.put(ERROR_CODE, code);
        result.put(ERROR_DESCRIPTION, description);
    }
}
