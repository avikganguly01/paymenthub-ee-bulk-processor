package org.mifos.processor.bulk.zeebe.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_FIGURES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_RATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.processor.bulk.operations.OperationsClient;
import org.mifos.processor.bulk.properties.OperationsAppProperties;
import org.mifos.processor.bulk.schema.BatchFigures;
import org.springframework.test.util.ReflectionTestUtils;

/** The batch aggregate against a stand-in for the BFF (PHEE-507). */
class AggregateWorkerTest {

    private HttpServer bff;
    private volatile int status;
    private volatile String body;
    private volatile boolean tokenGranted = true;
    private final AggregateWorker worker = new AggregateWorker();

    @BeforeEach
    void setUp() throws Exception {
        bff = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        bff.createContext("/api/v1/batch/", exchange -> {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        bff.createContext("/oauth/token", exchange -> {
            byte[] bytes = "{\"access_token\": \"t\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(tokenGranted ? 200 : 401, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        bff.start();

        worker.objectMapper = new ObjectMapper();
        ReflectionTestUtils.setField(worker, "operations",
                new OperationsClient(
                        RestClients.builder().build(), new OperationsAppProperties("http://127.0.0.1:" + bff.getAddress().getPort(), "u",
                                "p", "client", "", new OperationsAppProperties.Endpoints("/x", "/x", "/api/v1/batch/", "/oauth/token")),
                        new ObjectMapper()));
    }

    @AfterEach
    void tearDown() {
        bff.stop(0);
    }

    private Map<String, Object> aggregate() {
        return worker.run(Map.of("batchId", "batch-1", "tenantId", "greenbank", "completionRate", 40));
    }

    @Test
    void aSummaryGivesTheCompletionRate() {
        status = 200;
        body = "{\"total\":4,\"successful\":3}";

        Map<String, Object> result = aggregate();

        assertThat(result.get(COMPLETION_RATE)).isEqualTo(75);
        assertThat(result).doesNotContainKey(ERROR_DESCRIPTION);
    }

    @Test
    void aSummaryKeepsTheBatchsFiguresForTheStatusPush() {
        status = 200;
        body = "{\"total\":4,\"successful\":3,\"failed\":1,\"totalAmount\":52.10,\"failedAmount\":16,"
                + "\"file\":\"http://minio:9000/b/r.csv\",\"resultGeneratedAt\":\"2026-12-08T21:42:27Z\"}";

        assertThat(aggregate().get(BATCH_FIGURES)).isEqualTo(new ObjectMapper().convertValue(
                new BatchFigures(4L, 1L, 3L, "52.10", null, null, "16", "http://minio:9000/b/r.csv", "2026-12-08T21:42:27Z"), Map.class));
    }

    @Test
    void aBff401FailsTheBatchStatusWithTheCode() {
        status = 401;
        body = "{\"error\":\"unauthorized\"}";

        Map<String, Object> result = aggregate();

        assertThat(result).containsKey(ERROR_DESCRIPTION).containsEntry(COMPLETION_RATE, 40);
        assertThat(result.get(ERROR_CODE)).isEqualTo("401");
    }

    @Test
    void aBatchNotYetInTheBffIsARateOfZeroNotAFailure() {
        status = 404;
        body = "";

        Map<String, Object> result = aggregate();

        assertThat(result.get(COMPLETION_RATE)).isEqualTo(0);
        assertThat(result).doesNotContainKey(ERROR_DESCRIPTION);
    }

    @Test
    void aSummaryWithoutATotalFailsInsteadOfThrowing() {
        status = 200;
        body = "{\"successful\":3}";

        Map<String, Object> result = aggregate();

        assertThat(result).containsKey(ERROR_DESCRIPTION).containsEntry(COMPLETION_RATE, 40);
    }

    @Test
    void anEmptyBatchIsARateOfZero() {
        status = 200;
        body = "{\"total\":0,\"successful\":0}";

        assertThat(aggregate().get(COMPLETION_RATE)).isEqualTo(0);
    }

    @Test
    void noAccessTokenFailsTheBatchStatus() {
        tokenGranted = false;

        Map<String, Object> result = aggregate();

        assertThat(result).containsKey(ERROR_DESCRIPTION).containsEntry(COMPLETION_RATE, 40);
        assertThat(result.get(ERROR_CODE)).isEqualTo("401");
    }
}
