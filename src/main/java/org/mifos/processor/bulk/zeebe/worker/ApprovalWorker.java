package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.APPROVAL_FAILED;

import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public class ApprovalWorker extends BaseWorker {

    @Override
    public void setup() {
        newWorker(Worker.APPROVAL, step(vars -> workerConfig.isApprovalWorkerEnabled ? Map.of(APPROVAL_FAILED, false) : Map.of(), null));
    }
}
