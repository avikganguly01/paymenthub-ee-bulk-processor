package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FORMATTING_FAILED;

import java.util.Map;
import org.mifos.processor.bulk.steps.Formatting;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class FormattingWorker extends BaseWorker {

    @Autowired
    private Formatting formatting;

    @Override
    public void setup() {
        newWorker(Worker.FORMATTING, step(formatting::run, vars -> Map.of(FORMATTING_FAILED, true)));
    }
}
