package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;

import org.mifos.processor.bulk.lookup.AccountLookups;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class BatchAccountLookupWorker extends BaseWorker {

    @Autowired
    private AccountLookups lookups;

    @Override
    public void setup() {
        // the job key is the request ID: Zeebe keeps it when it runs the job again
        newWorker(Worker.BATCH_ACCOUNT_LOOKUP,
                (client, job) -> step(vars -> lookups.askForBatch(vars, job.getKey()), vars -> lookups.batchNotAsked(vars, job.getKey()))
                        .handle(client, job));
    }
}
