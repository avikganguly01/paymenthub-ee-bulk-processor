package org.mifos.processor.bulk.lookup;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.webclient.RestClients;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.mifos.processor.bulk.recording.BulkRecording;
import org.mifos.processor.bulk.zeebe.worker.AuthorizationWorker;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.util.ReflectionTestUtils;

/** Lookups, totals, callbacks and the authorization when another service fails and when Zeebe runs them again. */
class LookupRetriesTest extends BulkRecording {

    private static final Map<String, Object> BATCH = variables("""
            {"filename": "b.csv", "batchId": "b-1", "tenantId": "greenbank", "clientCorrelationId": "c-1", "completionRate": 40, "retry": 2,
             "registeringInstituteId": "SocialWelfare", "payerIdentifier": "27710101999", "currency": "USD", "totalAmount": 14}""");

    private static final Map<String, Object> ACCOUNT_LOOKUP = variables("""
            {"isRtpRequest": false, "tenantId": "greenbank", "channelRequest":
             "{\\"payee\\": {\\"partyIdInfo\\": {\\"partyIdType\\": \\"MSISDN\\", \\"partyIdentifier\\": \\"27710102999\\"}}}"}""");

    private static final String INTAKE_REJECTION = """
            {"instructionID": "r-9", "payeeFunctionalID": "27710102999", "status": "RJCT", "reasonCode": "AM02", "failureReason": "x",
             "amount": "7", "currency": "USD"}""";

    private static final String UNKNOWN_PAYEE = """
            {"instructionID": "r-0", "payeeFunctionalID": "27710102990", "status": "RJCT", "reasonCode": "AC03", "amount": "7",
             "currency": "USD", "failureReason": "The payee is not registered in the account mapper"}""";

    /** Account-mapper found the payee of row 1 only. */
    private static final String ANSWER = """
            {"requestID": "1", "beneficiaryDTOList": [{"payeeIdentity": "27710102991", "paymentModality": "01",
             "financialAddress": "acc-1", "bankingInstitutionCode": "bluebank"}]}""";

    private static final String FILE = HEADER + row(0, "GSMA", "", "") + row(1, "GSMA", "", "");

    @Test
    void aLookupThatCannotBeSentIsTriedAgain() {
        bucket.put("b.csv", FILE);
        loseAnswer("POST", "/accountLookup");

        List<Outcome> tries = threeTries("batchAccountLookup", BATCH);

        assertThat(tries).extracting(Outcome::retriesLeft).containsExactly(2, 1, null);
        assertThat(tries).extracting(Outcome::backoff).containsExactly(Duration.ofSeconds(10), Duration.ofSeconds(60), null);
        assertThat(tries.get(2).completed()).containsEntry("partyLookupFailed", true)
                .containsEntry("errorCode", "BATCH_ACCOUNT_LOOKUP_FAILED").containsEntry("batchAccountLookupAttempt", 1);
        assertThat(sent()).hasSize(3);
        assertThat(new HashSet<>(sent())).hasSize(1).first().asString()
                .contains("\"requestID\" : \"" + tries.get(2).completed().get("cachedTransactionId") + "\"");
    }

    @Test
    void theFailureSaysWhatAccountMapperAnswered() {
        bucket.put("b.csv", FILE);
        answer("POST", "/accountLookup", 500, "{}");

        assertThat(completedOnTheLastTry("batchAccountLookup", BATCH)).containsEntry("errorDescription",
                "The batch account lookup could not be started: account-mapper answered 500 to the batch account lookup");
    }

    @Test
    void theLookupStoresTheFileBeforeItAsks() {
        answer("POST", "/accountLookup", 202, "{}");
        bucket.put("b.csv", "id,request_id,payment_mode,payee_identifier,amount\n1,r-1,GSMA,27710102991,7\n");
        bucket.failUploadsAfter(0);

        assertThat(zeebe.run("batchAccountLookup", BATCH).retriesLeft()).isEqualTo(2);
        assertThat(sent()).isEmpty();

        bucket.failUploadsAfter(1);
        completed("batchAccountLookup", BATCH);
        assertThat(bucket.content("b.csv")).isEqualTo(HEADER + "1,r-1,GSMA,,,,27710102991,7,,,,,,,\n");
        assertThat(sent()).hasSize(1);
    }

    @ParameterizedTest(name = "{0} uploads work in the first run")
    @ValueSource(ints = { 0, 1, 99 })
    void aSecondRunKeepsTheRejectedRows(int uploads) {
        bucket.put("b.csv", FILE);
        Map<String, Object> job = after(BATCH, variables("{\"rejectedPayees\": [" + INTAKE_REJECTION + "]}"));
        job.put("batchAccountLookupCallback", ANSWER);
        bucket.failUploadsAfter(uploads);
        zeebe.run("batchAccountLookupCallback", job);
        bucket.failUploadsAfter(Integer.MAX_VALUE);

        Map<String, Object> second = completed("batchAccountLookupCallback", job);

        assertThat(json(second)).isEqualTo(json(variables("""
                {"partyLookupFailed": false, "batchAccountLookupRetry": false, "batchAccountLookup": true, "totalApprovedAmount": "7",
                 "totalApprovedCount": 1, "rejectedPayees": [%s, %s]}""".formatted(INTAKE_REJECTION, UNKNOWN_PAYEE))));
        assertThat(bucket.content("Result_b.csv")).isEqualTo(RESULT_HEADER + "0,r-0,GSMA,accountNumber,27710101999,accountNumber,"
                + "27710102990,7,USD,,,,Failed,404,\"Payee Identifier not found\",,\n");
        assertThat(bucket.content("b.csv")).isEqualTo(HEADER + row(1, "GSMA", "", "bluebank").replace(",x,,", ",x,acc-1,"));
    }

    @ParameterizedTest(name = "found: {0}")
    @ValueSource(strings = { "", "{\"payeeIdentity\": \"27710102990\"}, {\"payeeIdentity\": \"27710102991\"}" })
    void aSecondRunSaysTheSameWhenNobodyOrEverybodyIsFound(String found) {
        bucket.put("b.csv", FILE);
        Map<String, Object> job = after(BATCH, Map.of("batchAccountLookupCallback", "{\"beneficiaryDTOList\": [" + found + "]}"));
        Map<String, Object> first = completed("batchAccountLookupCallback", job);
        List<String> files = List.of(bucket.content("b.csv"), bucket.content("Result_b.csv"));

        assertThat(completed("batchAccountLookupCallback", job)).isEqualTo(first);

        assertThat(List.of(bucket.content("b.csv"), bucket.content("Result_b.csv"))).isEqualTo(files);
    }

    @ParameterizedTest
    @ValueSource(strings = { "{\"requestID\": \"1\"}", "null" })
    void anAnswerWithoutPayeesRejectsNobody(String answer) {
        bucket.put("b.csv", FILE);

        assertThat(completedOnTheLastTry("batchAccountLookupCallback", after(BATCH, Map.of("batchAccountLookupCallback", answer))))
                .containsEntry("partyLookupFailed", true);
        assertThat(bucket.content("b.csv")).isEqualTo(FILE);
    }

    @ParameterizedTest
    @ValueSource(strings = { "500", "none" })
    void anAccountLookupThatWasNotAcceptedStopsAfterTheLastTry(String answer) {
        if ("none".equals(answer)) {
            loseAnswer("GET", "/beneficiary");
        } else {
            answer("GET", "/beneficiary", 500, "{}");
        }

        assertThat(threeTries("accountLookup", ACCOUNT_LOOKUP)).extracting(Outcome::retriesLeft).containsExactly(2, 1, 0);

        assertThat(new HashSet<>(sent())).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource({ "batchAggregate, oops", "batchStatus, The batch status check failed: HTTP 500" })
    void totalsLeaveTheWaitingToTheWorkflow(String step, String error) {
        answer("POST", "/ops/oauth/token", 200, "{\"access_token\": \"t-1\"}");
        answer("GET", "/ops/api/v1/batch.*", 500, "oops");

        assertThat(completed(step, BATCH))
                .isEqualTo(Map.of("completionRate", 40, "retry", 3, "errorCode", "500", "errorDescription", error));
    }

    @Test
    void theDateSentToOpsAppIsTheTimeOfTheCall() {
        answer("POST", "/ops/oauth/token", 401, "{}");
        Instant before = Instant.now();

        completed("batchAggregate", BATCH);

        assertThat(Instant.parse(OTHERS.getAllServeEvents().get(0).getRequest().getHeader("X-Date"))).isBetween(before, Instant.now());
    }

    @ParameterizedTest
    @CsvSource({ "500, 500, Callback answered HTTP 500", "none, 0, Callback failed: no HTTP response" })
    void aFailedCallbackLeavesTheWaitingToTheWorkflow(String answer, int responseCode, String error) {
        answerClient(answer);

        assertThat(completed("sendCallback", callback())).containsEntry("callbackRetryCount", 2).containsEntry("responseCode", responseCode)
                .containsEntry("errorDescription", error).doesNotContainKey("callbackSuccessful");
        assertThat(completed("sendFailureCallback", callback()))
                .isEqualTo(Map.of("failureCallbackSent", false, "failureCallbackError", error));

        assertThat(sent()).hasSize(2);
    }

    @Test
    void aRedirectedCallbackIsNotFollowed() {
        answerClient("302");

        assertThat(completed("sendCallback", callback())).containsEntry("callbackRetryCount", 2).containsEntry("responseCode", 302);

        assertThat(sent()).hasSize(1);
    }

    @Test
    void theCallbackSaysThatItIsJson() {
        answerClient("200");

        completed("sendCallback", callback());

        assertThat(OTHERS.getAllServeEvents().get(0).getRequest().getHeader("Content-Type")).isEqualTo("application/json");
    }

    @Test
    @Timeout(20)
    void aSilentAuthorizerDoesNotBlockTheWorker(@Autowired AuthorizationWorker worker) {
        OTHERS.stubFor(post(urlPathMatching("/authorizer/.*")).willReturn(aResponse().withStatus(202).withFixedDelay(30_000)));
        Object client = ReflectionTestUtils.getField(worker, "http");
        ReflectionTestUtils.setField(worker, "http",
                RestClients.builder(RestClients.trustAll(), false, Duration.ofSeconds(1), Duration.ofSeconds(1)).build());
        try {
            Outcome outcome = zeebe.run("authorization", BATCH);

            assertThat(outcome.retriesLeft()).isEqualTo(2);
            assertThat(outcome.message()).isEqualTo("No answer: SocketTimeoutException");
        } finally {
            ReflectionTestUtils.setField(worker, "http", client);
        }
    }

    @AsShipped
    static class Shipped extends BulkRecording {

        @Test
        void aMissingAuthorizerStopsAtOnce() {
            Outcome outcome = zeebe.run("authorization", BATCH);

            assertThat(outcome.retriesLeft()).isZero();
            assertThat(outcome.message()).startsWith("No batch authorizer is configured (batch-authorization.contactpoint)");
        }
    }

    /** With one job key, as Zeebe does it. The harness counts on from the last one. */
    private List<Outcome> threeTries(String step, Map<String, Object> job) {
        AtomicLong lastKey = (AtomicLong) ReflectionTestUtils.getField(zeebe, "jobKeys");
        long key = lastKey.get();
        return List.of(3, 2, 1).stream().map(retries -> {
            lastKey.set(key);
            return zeebe.run(step, job, retries, 1);
        }).toList();
    }

    private static void answerClient(String answer) {
        if ("none".equals(answer)) {
            loseAnswer("POST", "/client");
        } else {
            OTHERS.stubFor(post(urlPathMatching("/client"))
                    .willReturn(aResponse().withStatus(Integer.parseInt(answer)).withHeader("Location", OTHERS_URL + "/elsewhere")));
        }
    }

    private static Map<String, Object> callback() {
        Map<String, Object> job = new HashMap<>(after(BATCH, variables("""
                {"completionThreshold": 95, "maxStatusRetry": 10, "maxCallbackRetry": 3, "callbackRetryCount": 1, "phases": [40, 60]}""")));
        job.put("X-CallbackURL", OTHERS_URL + "/client");
        return job;
    }
}
