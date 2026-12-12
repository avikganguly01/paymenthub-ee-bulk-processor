package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.camel.config.CamelProperties.BATCH_STATUS_FAILED;
import static org.mifos.processor.bulk.camel.config.CamelProperties.OPS_APP_ACCESS_TOKEN;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_FIGURES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_RATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.properties.OperationsAppProperties;
import org.mifos.processor.bulk.schema.BatchFigures;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-507: camel-http threw on a non-2xx, so the aggregate's "unsuccessful" branch never ran, and a BFF 401 became an
 * NPE in AggregateWorker and an incident. The route runs against a stand-in for the BFF.
 */
class BatchAggregateRouteTest {

    private HttpServer bff;
    private volatile int status;
    private volatile String body;
    private volatile boolean tokenGranted = true;
    private CamelContext camel;

    @BeforeEach
    void setUp() throws Exception {
        bff = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        bff.createContext("/api/v1/batch/", exchange -> {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        bff.start();

        BatchAggregateRoute route = new BatchAggregateRoute();
        route.objectMapper = new ObjectMapper();
        route.operationsAppProperties = new OperationsAppProperties("http://127.0.0.1:" + bff.getAddress().getPort(), "u", "p", "client",
                "", new OperationsAppProperties.Endpoints("/x", "/x", "/api/v1/batch/", "/oauth/token"));
        ReflectionTestUtils.setField(route, "completionThreshold", 90);
        camel = new DefaultCamelContext();
        camel.addRoutes(route);
        camel.addRoutes(new RouteBuilder() {

            @Override
            public void configure() {
                // stands for OperationsAuthRoute
                from("direct:get-access-token").process(exchange -> {
                    if (tokenGranted) {
                        exchange.setProperty(OPS_APP_ACCESS_TOKEN, "token");
                    } else {
                        exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 401);
                    }
                });
            }
        });
        camel.start();
    }

    @AfterEach
    void tearDown() {
        camel.stop();
        bff.stop(0);
    }

    private Exchange aggregate() {
        Exchange exchange = new DefaultExchange(camel);
        exchange.setProperty(BATCH_ID, "batch-1");
        return camel.createProducerTemplate().send(RouteId.BATCH_AGGREGATE.getValue(), exchange);
    }

    @Test
    void aSummaryGivesTheCompletionRate() {
        status = 200;
        body = "{\"total\":4,\"successful\":3}";

        Exchange exchange = aggregate();

        assertThat(exchange.getException()).isNull();
        assertThat(exchange.getProperty(COMPLETION_RATE)).isEqualTo(75);
        assertThat(exchange.getProperty(BATCH_STATUS_FAILED)).isNull();
    }

    @Test
    void aSummaryKeepsTheBatchsFiguresForTheStatusPush() {
        status = 200;
        body = "{\"total\":4,\"successful\":3,\"failed\":1,\"totalAmount\":52.10,\"failedAmount\":16,"
                + "\"file\":\"http://minio:9000/b/r.csv\",\"resultGeneratedAt\":\"2026-12-08T21:42:27Z\"}";

        assertThat(aggregate().getProperty(BATCH_FIGURES))
                .isEqualTo(new BatchFigures(4L, 1L, 3L, "52.10", null, null, "16", "http://minio:9000/b/r.csv", "2026-12-08T21:42:27Z"));
    }

    @Test
    void aBff401FailsTheBatchStatusWithTheCode() {
        status = 401;
        body = "{\"error\":\"unauthorized\"}";

        Exchange exchange = aggregate();

        assertThat(exchange.getException()).isNull();
        assertThat(exchange.getProperty(BATCH_STATUS_FAILED)).isEqualTo(true);
        assertThat(exchange.getProperty(ERROR_CODE)).isEqualTo("401");
    }

    @Test
    void aBatchNotYetInTheBffIsARateOfZeroNotAFailure() {
        status = 404;
        body = "";

        Exchange exchange = aggregate();

        assertThat(exchange.getProperty(COMPLETION_RATE)).isEqualTo(0);
        assertThat(exchange.getProperty(BATCH_STATUS_FAILED)).isNull();
    }

    @Test
    void aSummaryWithoutATotalFailsInsteadOfThrowing() {
        status = 200;
        body = "{\"successful\":3}";

        Exchange exchange = aggregate();

        assertThat(exchange.getException()).isNull();
        assertThat(exchange.getProperty(BATCH_STATUS_FAILED)).isEqualTo(true);
    }

    @Test
    void anEmptyBatchIsARateOfZero() {
        status = 200;
        body = "{\"total\":0,\"successful\":0}";

        assertThat(aggregate().getProperty(COMPLETION_RATE)).isEqualTo(0);
    }

    @Test
    void noAccessTokenFailsTheBatchStatus() {
        tokenGranted = false;

        Exchange exchange = aggregate();

        assertThat(exchange.getProperty(BATCH_STATUS_FAILED)).isEqualTo(true);
        assertThat(exchange.getProperty(ERROR_CODE)).isEqualTo("401");
    }
}
