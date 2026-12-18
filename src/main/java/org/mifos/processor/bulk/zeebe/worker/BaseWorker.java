package org.mifos.processor.bulk.zeebe.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.worker.JobHandler;
import jakarta.annotation.PostConstruct;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.mifos.processor.bulk.camel.routes.RouteId;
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
    protected CamelContext camelContext;

    @Autowired
    private ProducerTemplate producerTemplate;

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

    protected ProducerTemplate producerTemplate() {
        return producerTemplate;
    }

    public void sendToCamelRoute(RouteId routeId, Exchange exchange) {
        producerTemplate.send(routeId.getValue(), exchange);
    }

    /**
     * {@code producerTemplate.send} does not throw: a failing route leaves its exception on the exchange. Returns true
     * (and logs the exception) if the route failed that way, or if it set {@code failedProperty} to true.
     */
    protected boolean routeFailed(Exchange exchange, String failedProperty) {
        Exception exception = exchange.getException();
        if (exception != null) {
            logger.error("Route for exchange {} failed: {}", exchange.getExchangeId(), exception.getMessage(), exception);
            return true;
        }
        return failedProperty != null && Boolean.TRUE.equals(exchange.getProperty(failedProperty, Boolean.class));
    }

    /**
     * From {@link ZeebeProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a subclass's
     * can't override it.
     */
    @Autowired
    void useZeebePropertiesForBaseWorker(ZeebeProperties zeebe) {
        this.workerMaxJobs = zeebe.client().evenlyAllocatedMaxJobs();
    }
}
