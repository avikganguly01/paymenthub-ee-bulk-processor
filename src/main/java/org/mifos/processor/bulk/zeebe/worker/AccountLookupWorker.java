package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;

import org.mifos.processor.bulk.lookup.AccountLookups;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class AccountLookupWorker extends BaseWorker {

    @Autowired
    private AccountLookups lookups;

    @Override
    public void setup() {
        // the job key is the request ID: Zeebe keeps it when it runs the job again
        newWorker(Worker.ACCOUNT_LOOKUP, (client, job) -> step(vars -> lookups.ask(vars, job.getKey()), null).handle(client, job));
    }
}
