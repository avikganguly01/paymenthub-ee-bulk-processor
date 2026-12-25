package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ORDERING_FAILED;

import java.util.Map;
import org.mifos.processor.bulk.steps.Ordering;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class OrderingWorker extends BaseWorker {

    @Autowired
    private Ordering ordering;

    @Override
    public void setup() {
        newWorker(Worker.ORDERING, step(ordering::run, vars -> Map.of(ORDERING_FAILED, true)));
    }
}
