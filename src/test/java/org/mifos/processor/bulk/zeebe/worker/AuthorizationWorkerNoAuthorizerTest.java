package org.mifos.processor.bulk.zeebe.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import io.camunda.zeebe.client.api.worker.JobHandler;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.properties.BatchAuthorizationProperties;
import org.mifos.processor.bulk.properties.BatchAuthorizerSettings;
import org.mifos.processor.bulk.properties.MockPaymentSchemaProperties;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-411: bulk-processor has no default authorizer any more (it was mock-payment-schema). With authorization on and
 * none configured, the job raises an incident that names the setting; with authorization off, nothing is needed.
 */
class AuthorizationWorkerNoAuthorizerTest {

    private static final long KEY = 42L;

    private final JobClient client = mock(JobClient.class, RETURNS_DEEP_STUBS);

    private final Logger workerLog = (Logger) LoggerFactory.getLogger(AuthorizationWorker.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();

    @AfterEach
    void detachLog() {
        workerLog.detachAppender(logged);
    }

    private ListAppender<ILoggingEvent> captureLog() {
        logged.start();
        workerLog.addAppender(logged);
        return logged;
    }

    private static JobHandler handler(boolean authorizationOn) {
        ZeebeClient zeebe = mock(ZeebeClient.class, RETURNS_DEEP_STUBS);
        WorkerConfig config = mock(WorkerConfig.class);
        ReflectionTestUtils.setField(config, "isAuthorizationWorkerEnabled", authorizationOn);
        AuthorizationWorker worker = new AuthorizationWorker();
        ReflectionTestUtils.setField(worker, "zeebeClient", zeebe);
        ReflectionTestUtils.setField(worker, "workerConfig", config);
        worker.useBatchAuthorizationPropertiesForAuthorizationWorker(
                new BatchAuthorizationProperties("http://bp/authorization/callback", "", ""));
        worker.useMockPaymentSchemaPropertiesForAuthorizationWorker(
                new MockPaymentSchemaProperties("", new MockPaymentSchemaProperties.Endpoints("")));
        worker.setup();
        ArgumentCaptor<JobHandler> handler = ArgumentCaptor.forClass(JobHandler.class);
        verify(zeebe.newWorker().jobType(Worker.AUTHORIZATION.getValue())).handler(handler.capture());
        return handler.getValue();
    }

    private static ActivatedJob job() {
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(KEY);
        when(job.getVariablesAsMap()).thenReturn(new HashMap<>(
                Map.of("batchId", "B1", "totalAmount", "10", "currency", "USD", "payerIdentifier", "0413509790", "tenantId", "greenbank")));
        return job;
    }

    @Test
    void withAuthorizationOnAndNoAuthorizerTheJobRaisesAnIncidentNamingTheSetting() throws Exception {
        ActivatedJob job = job();

        handler(true).handle(client, job);

        verify(client.newFailCommand(job)).retries(0);
        verify(client.newFailCommand(job).retries(0).retryBackoff(any())).errorMessage(
                "No batch authorizer is configured (batch-authorization.contactpoint): set it, or turn authorization off (config.authorization.enabled)");
        verify(client, never()).newCompleteCommand(job);
    }

    @Test
    void withAuthorizationOffNoAuthorizerIsNeeded() throws Exception {
        ActivatedJob job = job();

        handler(false).handle(client, job);

        verify(client).newCompleteCommand(job);
        verify(client, never()).newFailCommand(job);
    }

    @Test
    void withAuthorizationOnAndNoAuthorizerStartupLogsTheIncidentMessageAtError() {
        ListAppender<ILoggingEvent> log = captureLog();

        handler(true);

        assertThat(log.list).filteredOn(event -> event.getLevel() == Level.ERROR).extracting(ILoggingEvent::getFormattedMessage)
                .containsExactly(AuthorizationWorker.noAuthorizerMessage());
    }

    @Test
    void withAuthorizationOffStartupLogsNoError() {
        ListAppender<ILoggingEvent> log = captureLog();

        handler(false);

        assertThat(log.list).noneMatch(event -> event.getLevel() == Level.ERROR);
    }

    @Test
    void theAuthorizationUrlIsTheAuthorizerThenTheBatchThenTheCommand() {
        BatchAuthorizerSettings settings = BatchAuthorizerSettings.resolve("http://ams:8080", null, "/batches/", null);

        assertThat(AuthorizationWorker.authorizationUrl(settings, "B1")).isEqualTo("http://ams:8080/batches/B1?command=authorize");
    }
}
