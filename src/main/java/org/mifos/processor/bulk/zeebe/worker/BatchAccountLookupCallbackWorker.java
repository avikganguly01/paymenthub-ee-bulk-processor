package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;

import java.util.Map;
import org.mifos.processor.bulk.lookup.AccountLookups;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class BatchAccountLookupCallbackWorker extends BaseWorker {

    @Autowired
    private AccountLookups lookups;

    @Override
    public void setup() {
        newWorker(Worker.BATCH_ACCOUNT_LOOKUP_CALLBACK, step(lookups::applyBatchAnswer,
                vars -> Map.of(PARTY_LOOKUP_FAILED, true, BATCH_ACCOUNT_LOOKUP_RETRY, false, "batchAccountLookup", true)));
    }
}
