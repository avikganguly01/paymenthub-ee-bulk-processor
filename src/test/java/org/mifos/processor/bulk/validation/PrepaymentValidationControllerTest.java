package org.mifos.processor.bulk.validation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.processor.bulk.closedloop.BankAccounts;
import org.mifos.processor.bulk.closedloop.ClosedLoopBanks;
import org.mifos.processor.bulk.config.BudgetAccountConfig;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.mifos.processor.bulk.format.RestRequestConvertor;
import org.mifos.processor.bulk.properties.CallbackProperties;
import org.mifos.processor.bulk.utility.Tenants;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * PHEE-491, {@code POST /batchtransactions/validation} through MockMvc: the requests it refuses before reading a row,
 * CSV and JSON instructions read the same way, and the 202-then-callback path. The payment modes are such that no
 * account is looked up: MOJALOOP is known but not checked here, anything else is an unknown mode.
 */
class PrepaymentValidationControllerTest {

    private static final String CSV = """
            id,request_id,payment_mode,payer_identifier_type,payer_identifier,payee_identifier_type,payee_identifier,amount,currency,note
            1,req-1,MOJALOOP,MSISDN,111,MSISDN,0413509790,10,USD,
            2,req-2,PIGEON,MSISDN,111,MSISDN,0413509791,10,USD,
            """;
    private static final String JSON = """
            [{"requestId":"req-1","paymentMode":"MOJALOOP","amount":"10","currency":"USD",
              "creditParty":[{"key":"MSISDN","value":"0413509790"}],"debitParty":[{"key":"MSISDN","value":"111"}]},
             {"requestId":"req-2","paymentMode":"PIGEON","amount":"10","currency":"USD",
              "creditParty":[{"key":"MSISDN","value":"0413509791"}],"debitParty":[{"key":"MSISDN","value":"111"}]}]
            """;

    private final BudgetAccountConfig budgetAccounts = mock(BudgetAccountConfig.class);
    private PrepaymentValidationController controller;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        PaymentModeConfiguration modes = mock(PaymentModeConfiguration.class);
        when(modes.getByMode("MOJALOOP")).thenReturn(mock(PaymentModeMapping.class));
        controller = new PrepaymentValidationController(RestClients.builder().build());
        ReflectionTestUtils.setField(controller, "tenants", new Tenants("greenbank, redbank"));
        ReflectionTestUtils.setField(controller, "paymentModes", modes);
        ReflectionTestUtils.setField(controller, "budgetAccounts", budgetAccounts);
        ReflectionTestUtils.setField(controller, "closedLoopBanks", mock(ClosedLoopBanks.class));
        ReflectionTestUtils.setField(controller, "bankAccounts", mock(BankAccounts.class));
        ReflectionTestUtils.setField(controller, "payeeDirectory", mock(PayeeDirectory.class));
        ReflectionTestUtils.setField(controller, "restRequestConvertor", new RestRequestConvertor());
        ReflectionTestUtils.setField(controller, "csvMapper", new CsvMapper());
        ReflectionTestUtils.setField(controller, "objectMapper", new ObjectMapper());
        ReflectionTestUtils.setField(controller, "callbackProperties", new CallbackProperties(3, "", false));
        mvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    private static MockHttpServletRequestBuilder json(String tenant, String correlationId) {
        MockHttpServletRequestBuilder request = post("/batchtransactions/validation").contentType(MediaType.APPLICATION_JSON).content(JSON);
        if (tenant != null) {
            request.header("Platform-TenantId", tenant);
        }
        if (correlationId != null) {
            request.header("X-CorrelationID", correlationId);
        }
        return request;
    }

    @Test
    void aMissingOrUnknownTenantIs400() throws Exception {
        mvc.perform(json(null, "c-1")).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorDescription").value("Missing or unknown Platform-TenantId"));
        mvc.perform(json("nobank", "c-1")).andExpect(status().isBadRequest());
    }

    @Test
    void aMissingCorrelationIdIs400() throws Exception {
        mvc.perform(json("greenbank", null)).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorDescription").value("X-CorrelationID is required"));
    }

    @Test
    void anUnknownProgrammeIs400_beforeAnythingIsChecked() throws Exception {
        mvc.perform(json("greenbank", "c-1").header("X-Registering-Institution-ID", "ins-1").header("X-Program-ID", "prog-9"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorDescription").value("No programme prog-9 for registering institution ins-1"));
    }

    @Test
    void aCallbackUrlThatIsNotHttpIs400() throws Exception {
        mvc.perform(json("greenbank", "c-1").header("X-CallbackURL", "direct:somewhere")).andExpect(status().isBadRequest());
    }

    @Test
    void unreadableOrEmptyInstructionsAre400() throws Exception {
        mvc.perform(json("greenbank", "c-1").content("not json")).andExpect(status().isBadRequest());
        mvc.perform(json("greenbank", "c-1").content("[]")).andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorDescription").value("No payment instructions"));
    }

    @Test
    void jsonInstructionsAreAnswered200WithTheResult() throws Exception {
        mvc.perform(json("greenbank", "c-1")).andExpect(status().isOk()).andExpect(jsonPath("$.clientCorrelationId").value("c-1"))
                .andExpect(jsonPath("$.numberOfInstructions").value(2)).andExpect(jsonPath("$.numberOfFailedCases").value(1))
                .andExpect(jsonPath("$.numberOfUncheckedCases").value(1))
                .andExpect(jsonPath("$.failedInstructions[0].instructionID").value("req-2"))
                .andExpect(jsonPath("$.failedInstructions[0].reasonCode").value("AG03"));
    }

    @Test
    void csvInstructionsAreReadLikeTheBatchUpload() throws Exception {
        mvc.perform(multipart("/batchtransactions/validation")
                .file(new MockMultipartFile("data", "batch.csv", "text/csv", CSV.getBytes(StandardCharsets.UTF_8)))
                .header("Platform-TenantId", "greenbank").header("X-CorrelationID", "c-2")).andExpect(status().isOk())
                .andExpect(jsonPath("$.numberOfInstructions").value(2)).andExpect(jsonPath("$.numberOfFailedCases").value(1))
                .andExpect(jsonPath("$.failedInstructions[0].instructionID").value("req-2"));
    }

    @Test
    void aMultipartRequestWithoutItsDataPartIs400() throws Exception {
        mvc.perform(multipart("/batchtransactions/validation")
                .file(new MockMultipartFile("other", "x.csv", "text/csv", CSV.getBytes(StandardCharsets.UTF_8)))
                .header("Platform-TenantId", "greenbank").header("X-CorrelationID", "c-3")).andExpect(status().isBadRequest());
    }

    @Test
    void withACallbackUrlItAnswers202_andPostsTheResultThere() throws Exception {
        CompletableFuture<String> received = new CompletableFuture<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/result", exchange -> {
            received.complete(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/result";
            mvc.perform(json("greenbank", "c-4").header("X-CallbackURL", url)).andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.clientCorrelationId").value("c-4")).andExpect(jsonPath("$.status").value("ACCEPTED"));

            JsonNode result = new ObjectMapper().readTree(received.get(10, TimeUnit.SECONDS));
            assertThat(result.get("clientCorrelationId").asText()).isEqualTo("c-4");
            assertThat(result.get("numberOfInstructions").asInt()).isEqualTo(2);
            assertThat(result.get("numberOfFailedCases").asInt()).isEqualTo(1);
            assertThat(result.get("failedInstructions").get(0).get("reasonCode").asText()).isEqualTo("AG03");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void theAddressIsCheckedAgainRightBeforeTheResultIsSent() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/result", exchange -> {
            requests.incrementAndGet();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            ReflectionTestUtils.setField(controller, "callbackProperties", new CallbackProperties(3, "", true));

            ReflectionTestUtils.invokeMethod(controller, "send", "http://127.0.0.1:" + server.getAddress().getPort() + "/result",
                    new PrepaymentValidation.Result("c-5", 0, 0, 0, List.of()));

            assertThat(requests.get()).isZero();
        } finally {
            server.stop(0);
        }
    }
}
