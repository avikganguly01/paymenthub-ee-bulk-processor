package org.mifos.processor.bulk.zeebe.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.worker.JobHandler;
import jakarta.annotation.PostConstruct;
import org.mifos.processor.bulk.properties.ZeebeProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public abstract class BaseWorker {

    @Autowired
    protected ZeebeClient zeebeClient;

    @Autowired
    protected CsvMapper csvMapper;

    @Autowired
    protected ObjectMapper objectMapper;

    private int workerMaxJobs;

    @Autowired
    protected WorkerConfig workerConfig;

    protected Logger logger = LoggerFactory.getLogger(this.getClass());

    @PostConstruct
    public abstract void setup();

    public void newWorker(Worker worker, JobHandler handler) {
        zeebeClient.newWorker().jobType(worker.getValue()).handler(handler).name(worker.getValue()).maxJobsActive(workerMaxJobs).open();
    }

    /** A worker whose jobs may run for {@code timeout} before Zeebe hands them to another worker. */
    public void newWorker(Worker worker, JobHandler handler, java.time.Duration timeout) {
        zeebeClient.newWorker().jobType(worker.getValue()).handler(handler).name(worker.getValue()).maxJobsActive(workerMaxJobs)
                .timeout(timeout).open();
    }

    /**
     * From {@link ZeebeProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a subclass's
     * can't override it.
     */
    @Autowired
    void useZeebePropertiesForBaseWorker(ZeebeProperties zeebe) {
        Integer maxJobs = zeebe.client().evenlyAllocatedMaxJobs();
        // a job's time starts when it is fetched, so no more jobs are fetched than there are threads
        this.workerMaxJobs = maxJobs != null ? maxJobs : Math.max(zeebe.client().maxExecutionThreads() / Worker.values().length, 1);
    }
}
