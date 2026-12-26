package org.mifos.processor.bulk.zeebe.worker;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.processor.bulk.callback.ClientCallbacks;
import org.mifos.processor.bulk.properties.CallbackProperties;
import org.springframework.test.util.ReflectionTestUtils;

/** Only a checked http(s) address is called (PHEE-515), and a failed batch's client is told so (PHEE-512). */
class SendCallbackTest {

    private static final String ANSWER = "what the target answers";

    private final List<String> received = new CopyOnWriteArrayList<>();
    private final CountDownLatch testIsOver = new CountDownLatch(1);
    private HttpServer server;
    private String address;
    private int status = 200;

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            received.add(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " "
                    + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] body = ANSWER.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.createContext("/silent", exchange -> {
            try {
                testIsOver.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
        });
        server.start();
        address = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        testIsOver.countDown();
        server.stop(0);
    }

    @Test
    void aValidCallbackUrlIsPostedTo() throws Exception {
        assertThat(send(address + "/batches/b1/callback?x=1", false)).containsEntry("callbackSuccessful", true);

        assertThat(received).hasSize(1);
        assertThat(received.get(0)).startsWith("POST /batches/b1/callback?x=1 ").contains("\"batchId\":\"b1\"");
    }

    @Test
    void anAddressThatIsNotHttpIsNeverCalled() throws Exception {
        assertThat(send("direct:internal-route", false)).doesNotContainKey("callbackSuccessful");
        assertThat(sendFailure("direct:internal-route").get("failureCallbackError")).asString().startsWith("Callback not sent: ");
    }

    @Test
    void aLoopbackCallbackIsRefusedOnceWithTheReasonAndNotRetried() throws Exception {
        Map<String, Object> result = send(address + "/cb", true);

        assertThat(received).isEmpty();
        assertThat(result).doesNotContainKey("callbackSuccessful").containsEntry("callbackRetryCount", 3);
        assertThat(result.get("errorDescription")).asString().contains("local address");
    }

    @Test
    void aFailedCallbackRecordsTheStatusOnly() throws Exception {
        status = 500;

        assertThat(send(address + "/cb", false)).containsEntry("errorDescription", "Callback answered HTTP 500");
        assertThat(sendFailure(address + "/cb"))
                .isEqualTo(Map.of("failureCallbackSent", false, "failureCallbackError", "Callback answered HTTP 500"));
        assertThat(received).hasSize(2);
    }

    /** A batch that connector-bulk handed off: it polls for the results (PHEE-486). */
    @ParameterizedTest
    @NullSource
    @ValueSource(strings = " ")
    void aBatchThatAskedForNoCallbackSendsNone_andIsntFailed(String none) throws Exception {
        assertThat(send(none, true))
                .isEqualTo(Map.of("callbackSuccessful", true, "callbackRetryCount", 1, "phases", List.of(), "responseCode", 200));
    }

    @Test
    void aFailedBatchsCallbackSaysWhy() throws Exception {
        assertThat(sendFailure(address + "/batches/c1/callback")).isEqualTo(Map.of("failureCallbackSent", true));

        assertThat(received).hasSize(1);
        assertThat(received.get(0)).startsWith("POST /batches/c1/callback ").contains("\"batchId\":\"b1\"")
                .contains("The batch failed: BATCH_ACCOUNT_LOOKUP_FAILED");
    }

    @Test
    @Timeout(20)
    void aTargetThatNeverAnswersTimesOut() throws Exception {
        assertThat(sendFailure(address + "/silent")).containsEntry("failureCallbackSent", false);
        assertThat(send(address + "/silent", false)).containsEntry("responseCode", 0);
    }

    @Test
    void aFailureCallbackToAClosedPortIsNotDelivered() throws Exception {
        int closed;
        try (ServerSocket socket = new ServerSocket(0)) {
            closed = socket.getLocalPort();
        }

        assertThat(sendFailure("http://127.0.0.1:" + closed + "/cb")).containsEntry("failureCallbackSent", false);
    }

    private static Map<String, Object> send(String address, boolean blockLocalAddresses) throws Exception {
        SendCallbackWorker worker = new SendCallbackWorker();
        ReflectionTestUtils.setField(worker, "callbacks", callbacks(blockLocalAddresses));
        return worker.run(job(address));
    }

    private static Map<String, Object> sendFailure(String address) throws Exception {
        SendFailureCallbackWorker worker = new SendFailureCallbackWorker();
        ReflectionTestUtils.setField(worker, "callbacks", callbacks(false));
        return worker.run(job(address));
    }

    private static ClientCallbacks callbacks(boolean blockLocalAddresses) {
        return new ClientCallbacks(RestClients.builder(RestClients.trustAll(), true, Duration.ofSeconds(1), Duration.ofSeconds(1)).build(),
                new CallbackProperties(3, "", blockLocalAddresses));
    }

    private static Map<String, Object> job(String address) {
        Map<String, Object> job = new HashMap<>(Map.of("batchId", "b1", "clientCorrelationId", "c1", "completionRate", 100,
                "completionThreshold", 95, "maxStatusRetry", 10, "maxCallbackRetry", 3, "callbackRetryCount", 1, "phases",
                new ArrayList<>(List.of(50, 100)), "errorCode", "BATCH_ACCOUNT_LOOKUP_FAILED"));
        job.put("X-CallbackURL", address);
        return job;
    }
}
