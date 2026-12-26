package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.connector.common.worker.StepHandler.step;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.mifos.processor.bulk.subbatch.SubBatches;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class InitSubBatchWorker extends BaseWorker {

    /**
     * How long one job may run: a CLOSEDLOOP sub-batch's account checks take up to their deadline (PHEE-486). Zeebe's
     * default of 5 minutes handed a long check to another worker while the first was still checking.
     */
    private static final Duration JOB_TIMEOUT = Duration.ofMinutes(10);

    @Autowired
    private SubBatches subBatches;

    @Override
    public void setup() {
        newWorker(Worker.INIT_SUB_BATCH, (client, job) -> {
            Map<String, Object> learned = new HashMap<>();
            step(variables -> subBatches.run(variables, learned), variables -> {
                learned.putAll(SubBatches.next(variables, false));
                return learned;
            }).handle(client, job);
        }, JOB_TIMEOUT);
    }
}
