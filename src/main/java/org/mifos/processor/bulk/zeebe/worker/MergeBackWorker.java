package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MERGE_COMPLETED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MERGE_FAILED;

import java.util.Map;
import org.mifos.processor.bulk.steps.MergeBack;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class MergeBackWorker extends BaseWorker {

    @Autowired
    private MergeBack mergeBack;

    @Override
    public void setup() {
        // completed too, else the workflow comes back to this step for ever
        newWorker(Worker.MERGE_BACK, step(mergeBack::run, vars -> Map.of(MERGE_FAILED, true, MERGE_COMPLETED, true)));
    }
}
