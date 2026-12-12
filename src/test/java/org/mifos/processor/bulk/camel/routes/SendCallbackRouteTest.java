package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_SUCCESS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_RATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MAX_CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PHASES;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-515: the batch callback went to {@code toD(X-CallbackURL)}, so the caller could name any Camel endpoint, such as
 * a {@code direct:} route of this service. Now only a checked http(s) URL is called, through a fixed HTTP endpoint.
 */
class SendCallbackRouteTest {

    private HttpServer server;
    private final List<String> received = new CopyOnWriteArrayList<>();
    private final AtomicInteger directCalls = new AtomicInteger();
    private CamelContext camel;
    private boolean blockLocal = false;
    private SendCallbackRoute routeUnderTest;
    private volatile int status = 200;
    private final String secretBody = "internal-service-secret";

    @BeforeEach
    void setUp() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            received.add(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " "
                    + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] body = secretBody.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();

        SendCallbackRoute route = new SendCallbackRoute();
        route.objectMapper = new ObjectMapper();
        ReflectionTestUtils.setField(route, "allowedHosts", "");
        // the test server is on 127.0.0.1; one test below turns the check back on
        ReflectionTestUtils.setField(route, "blockLocalAddresses", blockLocal);
        routeUnderTest = route;
        camel = new DefaultCamelContext();
        camel.addRoutes(route);
        camel.addRoutes(new RouteBuilder() {

            @Override
            public void configure() {
                // stands for any internal route an attacker might name
                from("direct:internal-route").process(exchange -> directCalls.incrementAndGet());
            }
        });
        camel.start();
    }

    @AfterEach
    void tearDown() {
        camel.stop();
        server.stop(0);
    }

    @Test
    void aValidCallbackUrlIsPostedTo() {
        Exchange exchange = send("http://127.0.0.1:" + server.getAddress().getPort() + "/batches/b1/callback?x=1");

        assertThat(received).hasSize(1);
        assertThat(received.get(0)).startsWith("POST /batches/b1/callback?x=1 ").contains("\"batchId\":\"b1\"");
        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isTrue();
    }

    @Test
    void aCamelEndpointAsTheCallbackUrlIsNeverCalled() {
        Exchange exchange = send("direct:internal-route");

        assertThat(directCalls).hasValue(0);
        assertThat(received).isEmpty();
        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isFalse();
    }

    @Test
    void aLoopbackCallbackIsRefusedOnceWithTheReasonAndNotRetried() {
        ReflectionTestUtils.setField(routeUnderTest, "blockLocalAddresses", true);

        Exchange exchange = send("http://127.0.0.1:" + server.getAddress().getPort() + "/cb");

        assertThat(received).isEmpty();
        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isFalse();
        assertThat(exchange.getProperty(ERROR_DESCRIPTION, String.class)).contains("local address");
        assertThat(exchange.getProperty(CALLBACK_RETRY, Integer.class)).isEqualTo(3);
    }

    @Test
    void aFailedCallbackRecordsTheStatusNotTheTargetsResponseBody() {
        status = 500;

        Exchange exchange = send("http://127.0.0.1:" + server.getAddress().getPort() + "/cb");

        assertThat(received).hasSize(1);
        assertThat(exchange.getProperty(ERROR_DESCRIPTION, String.class)).isEqualTo("Callback answered HTTP 500")
                .doesNotContain(secretBody);
    }

    @Test
    void aBatchThatAskedForNoCallbackSendsNone_andIsntFailed() {
        // a batch connector-bulk handed off: it polls for the results (PHEE-486)
        Exchange exchange = send(null);

        assertThat(received).isEmpty();
        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isTrue();
        assertThat(exchange.getProperty(CALLBACK_RETRY, Integer.class)).isEqualTo(1);
        assertThat(exchange.getProperty(PHASES, List.class)).isEmpty();
        assertThat(exchange.getProperty("responseCode", Integer.class)).as("the BPMN's gateway tests it").isEqualTo(200);
    }

    @Test
    void aBlankUrlIsNoCallbackToo() {
        Exchange exchange = send(" ");

        assertThat(received).isEmpty();
        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isTrue();
    }

    @Test
    void onlyAMissingUrlIsNoCallback() {
        assertThat(SendCallbackRoute.noCallbackAsked(null)).isTrue();
        assertThat(SendCallbackRoute.noCallbackAsked(" ")).isTrue();
        assertThat(SendCallbackRoute.noCallbackAsked("direct:internal-route")).isFalse();
    }

    private Exchange send(String callbackUrl) {
        Exchange exchange = new DefaultExchange(camel);
        exchange.setProperty(CALLBACK, callbackUrl);
        exchange.setProperty(COMPLETION_RATE, 100);
        exchange.setProperty(BATCH_ID, "b1");
        exchange.setProperty(CLIENT_CORRELATION_ID, "c1");
        exchange.setProperty(CALLBACK_RETRY, 1);
        exchange.setProperty(MAX_CALLBACK_RETRY, 3);
        exchange.setProperty(PHASES, new ArrayList<>(List.of(50, 100)));
        return camel.createProducerTemplate().send(RouteId.SEND_CALLBACK.getValue(), exchange);
    }

    // PHEE-512: a failed batch's callback

    private Exchange sendFailure(String callbackUrl) {
        Exchange exchange = new DefaultExchange(camel);
        exchange.setProperty(CALLBACK, callbackUrl);
        exchange.setProperty(BATCH_ID, "b1");
        exchange.setProperty(CLIENT_CORRELATION_ID, "c1");
        exchange.setProperty(SendCallbackRoute.FAILURE_MESSAGE, "The batch failed: BATCH_ACCOUNT_LOOKUP_FAILED - account-mapper down");
        return camel.createProducerTemplate().send(RouteId.SEND_FAILURE_CALLBACK.getValue(), exchange);
    }

    @Test
    void aFailedBatchsCallbackSaysWhy() {
        Exchange exchange = sendFailure("http://127.0.0.1:" + server.getAddress().getPort() + "/batches/c1/callback");

        assertThat(received).hasSize(1);
        assertThat(received.get(0)).startsWith("POST /batches/c1/callback ").contains("\"batchId\":\"b1\"")
                .contains("The batch failed: BATCH_ACCOUNT_LOOKUP_FAILED - account-mapper down");
        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isTrue();
    }

    @Test
    void aFailedBatchsCallbackIsCheckedLikeAnyOther() {
        Exchange exchange = sendFailure("direct:internal-route");

        assertThat(directCalls).hasValue(0);
        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isFalse();
        assertThat(exchange.getProperty(ERROR_DESCRIPTION, String.class)).startsWith("Callback not sent: ");
    }

    @Test
    void aFailedBatchsCallbackThatIsRefusedSaysSo() {
        status = 500;
        Exchange exchange = sendFailure("http://127.0.0.1:" + server.getAddress().getPort() + "/cb");

        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isFalse();
        assertThat(exchange.getProperty(ERROR_DESCRIPTION, String.class)).isEqualTo("Callback answered HTTP 500");
    }

    @Test
    void aFailureCallbackToATargetThatNeverAnswersTimesOut() throws Exception {
        // the timeouts are read when the route is built: a context of its own, with a short one
        SendCallbackRoute quick = new SendCallbackRoute();
        quick.objectMapper = new ObjectMapper();
        ReflectionTestUtils.setField(quick, "allowedHosts", "");
        ReflectionTestUtils.setField(quick, "blockLocalAddresses", false);
        quick.failureResponseTimeoutMs = 500;
        CamelContext quickCamel = new DefaultCamelContext();
        quickCamel.addRoutes(quick);
        quickCamel.start();
        HttpServer silent = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        silent.createContext("/", exchange -> {
            try {
                Thread.sleep(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
        });
        silent.start();
        try {
            long start = System.nanoTime();
            Exchange exchange = new DefaultExchange(quickCamel);
            exchange.setProperty(CALLBACK, "http://127.0.0.1:" + silent.getAddress().getPort() + "/cb");
            exchange.setProperty(BATCH_ID, "b1");
            exchange.setProperty(SendCallbackRoute.FAILURE_MESSAGE, "The batch failed");
            exchange = quickCamel.createProducerTemplate().send(RouteId.SEND_FAILURE_CALLBACK.getValue(), exchange);

            assertThat(java.time.Duration.ofNanos(System.nanoTime() - start)).isLessThan(java.time.Duration.ofSeconds(4));
            assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isNotEqualTo(Boolean.TRUE);
        } finally {
            silent.stop(0);
            quickCamel.stop();
        }
    }

    @Test
    void aFailureCallbackToAClosedPortIsNotDelivered() throws Exception {
        int closed;
        try (java.net.ServerSocket socket = new java.net.ServerSocket(0)) {
            closed = socket.getLocalPort();
        }
        Exchange exchange = sendFailure("http://127.0.0.1:" + closed + "/cb");

        assertThat(exchange.getProperty(CALLBACK_SUCCESS, Boolean.class)).isNotEqualTo(Boolean.TRUE);
    }
}
