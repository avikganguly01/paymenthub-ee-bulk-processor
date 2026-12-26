package org.mifos.processor.bulk.subbatch;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.http.Fault;
import io.grpc.Status;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.mifos.processor.bulk.properties.ChannelProperties;
import org.mifos.processor.bulk.properties.ZeebeProperties;
import org.mifos.processor.bulk.recording.BulkRecording;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

/** {@code initSubBatch} when channel, the bucket or Zeebe fails, and when Zeebe runs it again. */
class SubBatchesTest extends BulkRecording {

    private static final Map<String, Object> JOB = variables("""
            {"filename": "b.csv", "batchId": "b-1", "tenantId": "greenbank", "subBatches": ["s.csv", "t.csv"],
             "initSuccessSubBatches": [], "initFailureSubBatches": []}""");

    private static final String THREE_ROWS = HEADER + row(0, "GSMA", "", "") + row(1, "GSMA", "", "") + row(2, "GSMA", "", "");

    /** Stands for an answer that never comes. */
    private static final int LOST = 0;

    @Autowired
    private SubBatches subBatches;

    @Autowired
    private ChannelClient channel;

    @BeforeEach
    void aSubBatchOfThreeRows() {
        bucket.put("s.csv", THREE_ROWS);
    }

    @Test
    void acceptedRowsAreDone() {
        channelAnswers(200, 200, 200);

        assertListed(completed("initSubBatch", JOB), true);
    }

    @ParameterizedTest
    @CsvSource({ "400, 200, 200", "200, 400, 200", "200, 200, 400" })
    void aRefusedRowFailsTheSubBatch(int first, int second, int third) {
        channelAnswers(first, second, third);

        assertListed(completed("initSubBatch", JOB), false);
        assertThat(idsSent()).containsExactly("r-0", "r-1", "r-2");
    }

    @ParameterizedTest
    @ValueSource(ints = { 504, 409, 406, 500, 202, 302, LOST })
    void oneUnclearRowRunsTheSubBatchAgain(int unclear) {
        channelAnswers(200, unclear, 200);

        Outcome first = zeebe.run("initSubBatch", JOB);

        assertTriedAgain(first);
        assertThat(first.message()).isEqualTo("1 of 3 rows of s.csv got no clear answer from channel");
        assertThat(idsSent()).containsExactly("r-0", "r-1", "r-2");
        List<String> firstRequests = sent();
        OTHERS.resetRequests();
        channelAnswers(200, 200, 200);

        assertListed(completed("initSubBatch", JOB), true);
        assertThat(sent()).isEqualTo(firstRequests);
    }

    @Test
    void refusedAndUnclearIsTriedAgain() {
        channelAnswers(400, 504, 200);

        assertTriedAgain(zeebe.run("initSubBatch", JOB));
        assertThat(idsSent()).hasSize(3);
    }

    /** Nobody listens, nobody knows the host, or nobody signed the certificate. */
    @ParameterizedTest
    @CsvSource({ "https://localhost:1, HttpHostConnectException", "https://unknown.invalid, UnknownHostException",
            "the test server, SSLHandshakeException" })
    void anUnreachableChannelEndsTheAttempt(String address, String problem) {
        ChannelClient unreachable = spy(new ChannelClient(RestClients.builder().build(),
                new ChannelProperties(address.replace("the test server", "https://localhost:" + OTHERS.httpsPort()))));
        ReflectionTestUtils.setField(subBatches, "channel", unreachable);
        try {
            Outcome outcome = zeebe.run("initSubBatch", JOB);
            assertTriedAgain(outcome);
            assertThat(outcome.message()).isEqualTo("Channel can't be reached at row 1 of 3 of s.csv: " + problem);
        } finally {
            ReflectionTestUtils.setField(subBatches, "channel", channel);
        }
        verify(unreachable).send(any(), any(), any());
        assertThat(sent()).isEmpty();
    }

    @Test
    void theLastTryMovesOn() {
        channelAnswers(200, 504, 200);

        Map<String, Object> completed = completedOnTheLastTry("initSubBatch", JOB);

        assertListed(completed, false);
        assertThat(completed).containsEntry("filename", "s.csv").containsEntry("resultFile", "Result_s.csv")
                .containsEntry("totalAmount", 21).containsEntry("ongoingAmount", 21).containsEntry("failedAmount", 0)
                .containsEntry("completedAmount", 0);
        bucket.put("t.csv", THREE_ROWS);
        channelAnswers(200, 200, 200);
        assertThat(completed("initSubBatch", after(JOB, completed))).containsEntry("remainingSubBatch", 0)
                .containsEntry("subBatches", List.of()).containsEntry("initSuccessSubBatches", List.of("t.csv"))
                .containsEntry("initFailureSubBatches", List.of("s.csv"));
    }

    @ParameterizedTest
    @CsvSource({ "'r-1', ''", "'r-1', ' '", "request_id, unknown_column" })
    void aRowWithoutARequestIdHasAFixedId(String from, String to) {
        bucket.put("s.csv", THREE_ROWS.replace(from, to));
        answer("POST", "/ch/channel/gsma/transfer", 504, "");
        assertTriedAgain(zeebe.run("initSubBatch", JOB));
        List<String> firstIds = idsSent();
        OTHERS.resetRequests();

        zeebe.run("initSubBatch", JOB);

        assertThat(firstIds).doesNotHaveDuplicates().hasSize(3).element(1).isEqualTo("s-2");
        assertThat(idsSent()).isEqualTo(firstIds);
    }

    @ParameterizedTest
    @ValueSource(strings = { "r-0", "r-0 " })
    void theSecondRowWithAnIdIsNotSent(String second) {
        bucket.put("s.csv", THREE_ROWS.replace("r-1", second));
        channelAnswers(200, 200, 200);

        assertListed(completed("initSubBatch", JOB), false);
        assertThat(idsSent()).containsExactly("r-0", "r-2");
    }

    /** The header would have a question mark for the digit, and for the digit of any other row. */
    @Test
    void aRowWithAnIdThatAHeaderCannotCarryIsNotSent() {
        bucket.put("s.csv", THREE_ROWS.replace("r-1", "r-१"));
        channelAnswers(200, 200, 200);

        assertListed(completed("initSubBatch", JOB), false);
        assertThat(idsSent()).containsExactly("r-0", "r-2");
    }

    @Test
    void aRowWithAnAccentInItsIdIsSent() {
        bucket.put("s.csv", THREE_ROWS.replace("r-1", "r-é"));

        completed("initSubBatch", JOB);

        assertThat(idsSent()).containsExactly("r-0", "r-é", "r-2");
    }

    @Test
    void aHandedOverRowWithoutARequestIdIsNotSent() {
        bucket.put("s.csv", THREE_ROWS.replace("r-1", ""));
        channelAnswers(200, 200, 200);

        assertListed(completed("initSubBatch", after(JOB, Map.of("programBatchId", "p-1"))), false);
        assertThat(idsSent()).containsExactly("r-0", "r-2");
    }

    @Test
    void aHandOverIsTriedOnce() {
        bucket.put("s.csv", HEADER + row(0, "SLCB", "", ""));
        zeebe.failStarts(Status.Code.DEADLINE_EXCEEDED);
        clearInvocations(zeebe.client());

        Map<String, Object> completed = completed("initSubBatch", JOB);

        assertListed(completed, false);
        assertThat(completed).containsEntry("paymentMode", "SLCB").containsEntry("debulkingDfspid", "greenbank");
        verify(zeebe.client()).newCreateInstanceCommand();
    }

    /** With three tries left, too. */
    @Test
    void aHandOverThatFailsStillNamesTheRejectedPayees() {
        bucket.put("s.csv", HEADER + row(0, "CLOSEDLOOP", "", "") + row(1, "CLOSEDLOOP", "", ""));
        theSecondPayeeHasNoAccount();
        bucket.failUploadsAfter(0);

        Map<String, Object> completed = completed("initSubBatch", JOB);

        assertListed(completed, false);
        assertThat(json(completed.get("rejectedPayees"))).contains("\"instructionID\" : \"r-1\"");
        assertThat(zeebe.started()).isEmpty();
    }

    @Test
    void aFileThatCannotBeReadIsTriedAgain() {
        channelAnswers(200, 200, 200);
        bucket.failNext(1);

        assertTriedAgain(zeebe.run("initSubBatch", JOB));
        assertThat(sent()).isEmpty();
        assertListed(completed("initSubBatch", JOB), true);
    }

    @Test
    void theReportOfUnpaidRowsIsTriedAgain() {
        bucket.put("s.csv", HEADER + row(0, "CASH", "", ""));
        bucket.failUploadsAfter(0);

        assertTriedAgain(zeebe.run("initSubBatch", JOB));
    }

    /** Zeebe never heard that the first run was done. */
    @ParameterizedTest
    @CsvSource({ "CASH, Result_s.csv", "CLOSEDLOOP, checked_s.csv" })
    void aSecondRunWritesTheSame(String mode, String written) {
        bucket.put("s.csv", HEADER + row(0, mode, "", "") + row(1, mode, "", ""));
        theSecondPayeeHasNoAccount();
        Map<String, Object> first = completed("initSubBatch", JOB);
        String content = bucket.content(written);

        assertThat(completed("initSubBatch", JOB)).isEqualTo(first);
        assertThat(bucket.content(written)).isEqualTo(content).contains("r-0");
    }

    /** A job's time starts when it is fetched, not when a thread takes it. */
    @Test
    void noMoreJobsAreFetchedThanThereAreThreads(@Autowired ZeebeProperties settings) {
        assertThat(zeebe.jobTypes().stream().mapToInt(zeebe::maxJobsActive).sum())
                .isLessThanOrEqualTo(settings.client().maxExecutionThreads());
    }

    private static void assertTriedAgain(Outcome outcome) {
        assertThat(outcome.completed()).isNull();
        assertThat(outcome.retriesLeft()).isEqualTo(2);
        assertThat(outcome.backoff()).isEqualTo(Duration.ofSeconds(10));
    }

    private static void assertListed(Map<String, Object> completed, boolean sent) {
        assertThat(completed).containsEntry("remainingSubBatch", 1).containsEntry("subBatches", List.of("t.csv"))
                .containsEntry("initSuccessSubBatches", sent ? List.of("s.csv") : List.of())
                .containsEntry("initFailureSubBatches", sent ? List.of() : List.of("s.csv"));
    }

    private static void channelAnswers(int... statuses) {
        for (int row = 0; row < statuses.length; row++) {
            ResponseDefinitionBuilder answer = statuses[row] == LOST ? aResponse().withFault(Fault.EMPTY_RESPONSE)
                    : aResponse().withStatus(statuses[row]);
            OTHERS.stubFor(post(urlPathMatching("/ch/channel/gsma/transfer")).withHeader("X-CorrelationID", equalTo("r-" + row))
                    .willReturn(answer));
        }
    }

    private static void theSecondPayeeHasNoAccount() {
        answer("GET", "/bank/ams/accounts/.*/status", 200, "{\"accountStatus\": \"savingsAccountStatusType.active\"}");
        answer("GET", "/bank/ams/accounts/MSISDN/27710102991/status", 404, "{\"errorDescription\": \"No account for MSISDN\"}");
    }

    private static List<String> idsSent() {
        return OTHERS.getAllServeEvents().reversed().stream().map(event -> event.getRequest().getHeader("X-CorrelationID")).toList();
    }
}
