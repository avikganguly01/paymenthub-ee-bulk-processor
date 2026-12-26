package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;

import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class PartyLookupWorker extends BaseWorker {

    @Override
    public void setup() {
        newWorker(Worker.PARTY_LOOKUP,
                step(vars -> workerConfig.isPartyLookUpWorkerEnabled ? Map.of(PARTY_LOOKUP_FAILED, false) : Map.of(), null));
    }
}
