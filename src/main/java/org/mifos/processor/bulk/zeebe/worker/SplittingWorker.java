package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.SPLITTING_FAILED;

import java.util.Map;
import org.mifos.processor.bulk.steps.Splitting;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class SplittingWorker extends BaseWorker {

    @Autowired
    private Splitting splitting;

    @Override
    public void setup() {
        newWorker(Worker.SPLITTING, step(splitting::run, vars -> Map.of(SPLITTING_FAILED, true)));
    }
}
