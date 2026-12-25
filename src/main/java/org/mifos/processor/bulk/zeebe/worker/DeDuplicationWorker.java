package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.DE_DUPLICATION_FAILED;

import java.util.Map;
import org.mifos.processor.bulk.steps.Deduplication;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class DeDuplicationWorker extends BaseWorker {

    @Autowired
    private Deduplication deduplication;

    @Override
    public void setup() {
        newWorker(Worker.DE_DEPLICATION, step(deduplication::run, vars -> Map.of(DE_DUPLICATION_FAILED, true)));
    }
}
