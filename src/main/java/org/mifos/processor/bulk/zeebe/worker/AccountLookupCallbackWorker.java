package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;

import org.mifos.processor.bulk.lookup.AccountLookups;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class AccountLookupCallbackWorker extends BaseWorker {

    @Autowired
    private AccountLookups lookups;

    @Override
    public void setup() {
        newWorker(Worker.ACCOUNT_LOOKUP_CALLBACK, step(lookups::applyAnswer, null));
    }
}
