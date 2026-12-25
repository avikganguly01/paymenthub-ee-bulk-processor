package org.mifos.processor.bulk.recording;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.containing;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mockingDetails;

import com.github.tomakehurst.wiremock.http.Fault;
import io.camunda.zeebe.client.api.command.SetVariablesCommandStep1;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;

/** The steps that ask another service something, and those that tell the client how its batch is doing. */
class OtherStepsTest extends BulkRecording {

    private static final Map<String, Object> BATCH = variables("""
            {"filename": "b.csv", "batchId": "b-1", "tenantId": "greenbank", "clientCorrelationId": "c-1"}""");

    private static final String TRANSFER = """
            {"payer": {"partyIdInfo": {"partyIdType": "MSISDN", "partyIdentifier": "27710101999"}},
             "payee": {"partyIdInfo": {"partyIdType": "%s", "partyIdentifier": "%s"%s}},
             "amount": {"amount": "7", "currency": "USD"}}""";

    private static final Map<String, Object> EARLIER_REJECTION = variables("""
            {"instructionID": "r-9", "payeeFunctionalID": "27710102999", "status": "RJCT", "reasonCode": "AM02",
             "failureReason": "x", "amount": "7", "currency": "USD"}""");

    @ParameterizedTest
    @CsvSource({ "MSISDN, +27710102999, false, payeeIdentity=%2B27710102999&paymentModality=01",
            "ACCOUNT_ID, a b&c, false, payeeIdentity=a+b%26c&paymentModality=00",
            "EMAIL, p@example.org, false, payeeIdentity=p%40example.org&paymentModality=EMAIL",
            "ACCOUNT_ID, 900001, true, payeeIdentity=27710101999&paymentModality=01" })
    void accountLookupAsksForThePartyThatGetsTheRequest(String type, String identifier, boolean requestToPay, String query) {
        answer("GET", "/beneficiary", 202, "{}");
        Map<String, Object> job = accountLookup(type, identifier, requestToPay);

        Map<String, Object> completed = completed("accountLookup", job);

        Object key = completed.get("cachedTransactionId");
        assertThat(json(after(job, completed))).isEqualTo(json(after(job, variables("""
                {"accountLookupRetryCount": 1, "cachedTransactionId": %s, "initiatorFspId": "greenbank"}""".formatted(key)))));
        assertThat(sent()).containsExactly("""
                GET /beneficiary?%s&requestId=%s
                x-callbackurl: %s/accountLookupCallback
                x-registering-institution-id: SocialWelfare
                """.formatted(query, key, OTHERS_URL));
    }

    /** No callback will come, so the workflow waits until its timer ends it. */
    @ParameterizedTest
    @ValueSource(strings = { "500", "none" })
    void today_anAccountLookupThatWasNotAcceptedLooksAccepted(String answer) {
        answerOrNot("GET", "/beneficiary", answer);

        assertThat(completedOnTheLastTry("accountLookup", accountLookup("MSISDN", "27710102999", false)))
                .containsKeys("cachedTransactionId", "initiatorFspId");
    }

    @Test
    void theLookedUpPayeeReplacesTheOneInTheRequest() {
        String request = TRANSFER.formatted("MSISDN", "27710102999", "");
        Map<String, Object> job = after(BATCH, Map.of("channelRequest", request, "payeePartyId", "900001", "partyLookupFspId", "bluebank"));

        Map<String, Object> after = after(job, completed("accountLookupCallback", job));

        String replaced = (String) after.get("channelRequest");
        assertThat(json(parsed(replaced))).isEqualTo(json(parsed(TRANSFER.formatted("MSISDN", "900001", ", \"fspId\": \"bluebank\""))));
        assertThat(after).isEqualTo(after(job, Map.of("channelRequest", replaced, "originChannelRequest", request)));
    }

    @Test
    void anAccountLookupAnswerWithoutAPayeeStopsTheWorkflow() {
        Map<String, Object> job = after(BATCH, Map.of("channelRequest", TRANSFER.formatted("MSISDN", "27710102999", "")));

        assertThat(zeebe.run("accountLookupCallback", job, 1, 1).retriesLeft()).isZero();
    }

    @ParameterizedTest
    @CsvSource({ "{}, 1", "{\"batchAccountLookupAttempt\": 1}, 2" })
    void batchAccountLookupAsksForAllPayees(String earlier, int attempt) {
        String file = HEADER + row(0, "MOJALOOP", "", "") + row(1, "GSMA", "", "");
        bucket.put("b.csv", file);
        answer("POST", "/accountLookup", 202, "{}");
        Map<String, Object> job = after(after(BATCH, Map.of("registeringInstituteId", "SocialWelfare")), variables(earlier));

        Map<String, Object> completed = completed("batchAccountLookup", job);

        Object key = completed.get("cachedTransactionId");
        assertThat(json(after(job, completed))).isEqualTo(json(after(job, variables("""
                {"batchAccountLookupAttempt": %d, "cachedTransactionId": %s, "partyLookupFailed": false}""".formatted(attempt, key)))));
        assertThat(sent()).containsExactly("""
                POST /accountLookup
                content-type: application/json
                x-callbackurl: %s/batchAccountLookupCallback
                x-registering-institution-id: SocialWelfare
                """.formatted(OTHERS_URL) + json(parsed("""
                {"requestID": "%s", "sourceBBID": "SocialWelfare", "beneficiaries": [
                  {"payeeIdentity": "27710102990", "paymentModality": "", "financialAddress": "", "bankingInstitutionCode": ""},
                  {"payeeIdentity": "27710102991", "paymentModality": "", "financialAddress": "", "bankingInstitutionCode": ""}]}"""
                .formatted(key))));
        assertThat(bucket.content("b.csv")).isEqualTo(file);
    }

    @ParameterizedTest
    @ValueSource(strings = { "500", "none", "missing", "unreachable" })
    void aBatchAccountLookupThatCannotBeSentSaysSoOnItsLastTry(String problem) {
        assertThat(failedBatchAccountLookup(problem)).containsEntry("partyLookupFailed", true).containsEntry("errorCode",
                "BATCH_ACCOUNT_LOOKUP_FAILED");
    }

    @Test
    void today_theReasonNamesTheProgramsOwnClass() {
        assertThat(failedBatchAccountLookup("500")).containsEntry("errorDescription", "The batch account lookup could not be started: "
                + "IllegalStateException: account-mapper answered 500 to the batch account lookup");
    }

    @ParameterizedTest
    @CsvSource({ "27710102990 27710102991, 01, 14", "27710102991, 1, 7", ", '', 0" })
    void payeesWithoutAnAccountAreLeftOutOfTheBatch(String payees, String rowsLeft, String amount) {
        bucket.put("b.csv", HEADER + row(0, "GSMA", "", "") + row(1, "GSMA", "", ""));
        Map<String, Object> job = after(BATCH,
                Map.of("rejectedPayees", List.of(EARLIER_REJECTION), "batchAccountLookupCallback", answerFor(payees)));
        List<Integer> found = rowsLeft.chars().mapToObj(id -> id - '0').toList();
        List<Integer> missing = Stream.of(0, 1).filter(id -> !found.contains(id)).toList();

        Map<String, Object> after = afterTheAnswer(job);

        assertThat(json(after)).isEqualTo(json(after(job,
                Map.of("partyLookupFailed", false, "batchAccountLookupRetry", false, "batchAccountLookup", true, "totalApprovedAmount",
                        amount, "totalApprovedCount", found.size(), "rejectedPayees",
                        Stream.concat(Stream.of(EARLIER_REJECTION),
                                missing.stream()
                                        .map(id -> variables(
                                                """
                                                        {"instructionID": "r-%d", "payeeFunctionalID": "2771010299%1$d", "status": "RJCT", "reasonCode": "AC03", "amount": "7",
                                                         "currency": "USD", "failureReason": "The payee is not registered in the account mapper"}"""
                                                        .formatted(id))))
                                .toList()))));
        assertThat(bucket.content("b.csv")).isEqualTo(HEADER
                + found.stream().map(id -> row(id, "GSMA", "", "bluebank").replace(",x,,", ",x,acc-1,")).collect(Collectors.joining()));
        assertThat(bucket.content("Result_b.csv")).startsWith(RESULT_HEADER);
        assertThat(bucket.content("Result_b.csv").lines().skip(1)).hasSize(missing.size())
                .allMatch(row -> row.matches("[%s],r-.*,Failed,404,\"Payee Identifier not found\",.*".formatted(missing)));
    }

    @Test
    void today_aLookupAnswerThatIsAppliedAgainForgetsTheRejectedPayees() {
        bucket.put("b.csv", HEADER + row(0, "GSMA", "", "") + row(1, "GSMA", "", ""));
        Map<String, Object> job = after(BATCH, Map.of("batchAccountLookupCallback", answerFor("27710102991")));

        completed("batchAccountLookupCallback", job);
        completed("batchAccountLookupCallback", job);

        assertThat(bucket.content("Result_b.csv")).isEqualTo(RESULT_HEADER);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            ACCOUNT_VALIDATION_UNAVAILABLE | 1 | {"partyLookupFailed": false, "batchAccountLookupRetry": true, \
                                                  "batchAccountLookupRetryDelay": "PT10S"}
            ACCOUNT_VALIDATION_UNAVAILABLE | 2 | {"partyLookupFailed": false, "batchAccountLookupRetry": true, \
                                                  "batchAccountLookupRetryDelay": "PT20S"}
            ACCOUNT_VALIDATION_UNAVAILABLE | 3 | {"partyLookupFailed": true, "batchAccountLookupRetry": false, \
                                                  "errorCode": "BATCH_ACCOUNT_LOOKUP_FAILED", "errorDescription": "The payees' accounts \
            could not be checked: the account management system was unavailable for 3 attempt(s)"}
            CALLBACK_FAILED                | 1 | {"partyLookupFailed": true, "batchAccountLookupRetry": false, \
                                                  "errorCode": "BATCH_ACCOUNT_LOOKUP_FAILED", \
                                                  "errorDescription": "The batch account lookup failed: CALLBACK_FAILED"}
            """, quoteCharacter = '`')
    void aLookupThatFailedAsAWholeIsRepeatedOrEndsTheBatch(String errorCode, int attempt, String added) {
        completes("batchAccountLookupCallback",
                after(BATCH,
                        Map.of("batchAccountLookupAttempt", attempt, "rejectedPayees", List.of(EARLIER_REJECTION),
                                "batchAccountLookupCallback",
                                "{\"requestID\": \"1\", \"errorCode\": \"%s\", \"beneficiaryDTOList\": []}".formatted(errorCode))),
                added);
    }

    @ParameterizedTest
    @ValueSource(strings = { "missing", "unreachable", "unreadable", "not stored", "half stored" })
    void anAnswerThatCannotBeAppliedFailsTheLookupOnTheLastTry(String problem) {
        if (!"missing".equals(problem)) {
            bucket.put("b.csv", HEADER + row(0, "GSMA", "", ""));
        }
        breakStorage(problem);

        assertThat(completedOnTheLastTry("batchAccountLookupCallback",
                after(BATCH, Map.of("batchAccountLookupCallback", "unreadable".equals(problem) ? "oops" : answerFor("27710102990")))))
                .containsEntry("partyLookupFailed", true).containsEntry("batchAccountLookupRetry", false)
                .containsEntry("batchAccountLookup", true);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            200  | {"total": 3, "successful": 2, "failed": 1} | {"completionRate": 66, "retry": 3, "batchFigures": {"total": 3, "completed": 2, "failed": 1}}
            200  | {"total": 0, "successful": 0}              | {"completionRate": 0, "retry": 3, "batchFigures": {"total": 0, "completed": 0}}
            200  | {"total": 3, "successful": 2, "totalAmount": 21.50, "successfulAmount": 14.50, "pendingAmount": 0, "failedAmount": 7, \
            "file": "r.csv", "resultGeneratedAt": "2026-01-01"} | {"completionRate": 66, "retry": 3, "batchFigures": {"total": 3, \
            "completed": 2, "totalAmount": "21.50", "completedAmount": "14.50", "ongoingAmount": "0", "failedAmount": "7", \
            "resultFile": "r.csv", "resultGeneratedAt": "2026-01-01"}}
            200  | {"successful": 1}                          | {"completionRate": 40, "retry": 3, "errorCode": "200", \
            "errorDescription": "The batch summary has no total or successful count"}
            200  | <html/>                                    | {"completionRate": 40, "retry": 3, "errorCode": null, \
            "errorDescription": "The batch aggregate failed"}
            404  | {}                                         | {"completionRate": 0, "retry": 3}
            500  | oops                                       | {"completionRate": 40, "retry": 3, "errorCode": "500", \
            "errorDescription": "oops"}
            none |                                            | {"completionRate": 40, "retry": 3, "errorCode": null, \
            "errorDescription": "The batch aggregate failed"}
            """)
    void batchAggregateTellsHowMuchOfTheBatchIsPaid(String status, String summary, String added) {
        answerToken();
        answerSummary(status, summary);

        completes("batchAggregate", after(BATCH, Map.of("completionRate", 40, "retry", 2)), added);

        assertThat(sent().subList(0, 2)).containsExactly(TOKEN_REQUEST, """
                GET /ops/api/v1/batch/b-1
                authorization: Bearer t-1
                platform-tenantid: greenbank
                """);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            200  | {"total": 3, "successful": 2} | 66 |
            200  | {"total": 0, "successful": 0} | 0  |
            200  | {"successful": 1}             | 0  |
            200  | <html/>                       | 40 |
            404  | {}                            | 0  |
            500  | oops                          | 40 | 500
            none |                               | 40 |
            """)
    void batchStatusTellsHowMuchOfTheBatchIsPaid(String status, String summary, int completionRate, String errorCode) {
        answerToken();
        answerSummary(status, summary);

        Map<String, Object> completed = completed("batchStatus", after(BATCH, Map.of("completionRate", 40, "retry", 2)));

        assertThat(completed).containsEntry("completionRate", completionRate).containsEntry("retry", 3);
        assertThat(completed.get("errorCode")).isEqualTo(errorCode);
        assertThat(sent().subList(0, 2)).containsExactly(TOKEN_REQUEST, """
                GET /ops/api/v1/batch?batchId=b-1
                authorization: Bearer t-1
                platform-tenantid: greenbank
                """);
    }

    @Test
    void today_theStatusErrorNamesTheProgramsOwnClass() {
        answerToken();
        answerSummary("500", "oops");

        assertThat(completed("batchStatus", BATCH)).containsEntry("errorDescription", "The batch status check failed: InternalServerError");
    }

    @ParameterizedTest
    @CsvSource({ "batchAggregate, 401, {}, 401", "batchStatus, 401, {}, ", "batchAggregate, 200, {}, 200", "batchStatus, 200, {}, " })
    void withoutATokenTheSummaryIsNotRead(String step, int status, String answer, String errorCode) {
        answer("POST", "/ops/oauth/token", status, answer);

        Map<String, Object> completed = completed(step, after(BATCH, Map.of("completionRate", 40, "retry", 2)));

        assertThat(completed).containsEntry("completionRate", 40).containsEntry("retry", 3).containsEntry("errorCode", errorCode);
        assertThat(sent()).containsExactly(TOKEN_REQUEST);
    }

    @Test
    void today_theDateSentToOpsAppIsAlwaysTheOneOfTheStart() {
        answer("POST", "/ops/oauth/token", 401, "{}");
        completed("batchAggregate", BATCH);
        completed("batchAggregate", BATCH);

        assertThat(OTHERS.getAllServeEvents()).extracting(event -> event.getRequest().getHeader("X-Date")).hasSize(2).doesNotContainNull()
                .satisfies(dates -> assertThat(dates.get(0)).isEqualTo(dates.get(1)));
    }

    private static final String TOKEN_REQUEST = """
            POST /ops/oauth/token
            authorization: Basic Y2xpZW50Og==
            content-type: application/x-www-form-urlencoded
            platform-tenantid: greenbank
            grant_type=password&username=bulk&password=p%25ss+w%2Brd""";

    private static final String REFUSED_ADDRESS = """
            {"callbackRetryCount": 3, "phases": [60], "responseCode": 0, "errorCode": null, "errorDescription": "Callback not sent: %s"}""";

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            10 | 1  | [20, 40]     |       | [20, 40]
            40 | 1  | [20, 40, 60] | sent  | [60]
            50 | 1  | [60, 80]     |       | [60, 80]
            10 | 10 | [20, 40]     | sent  | [20, 40]
            95 | 1  | [100]        | sent  | [100]
            """)
    void theClientHearsOfEachPhaseOnce(int completionRate, int retry, String phases, String sent, String phasesLeft) {
        answer("POST", "/client", 200, "");
        Map<String, Object> job = after(callback(OTHERS_URL + "/client?a=b"),
                Map.of("completionRate", completionRate, "retry", retry, "phases", parsed(phases)));

        completes("sendCallback", job, """
                {"callbackSuccessful": true, "responseCode": 200, "callbackRetryCount": %d, "phases": %s}""".formatted(sent == null ? 0 : 1,
                phasesLeft));

        assertThat(sentToClient()).isEqualTo(sent == null ? List.of()
                : List.of("""
                        POST /client?a=b
                        """ + json(parsed("""
                        {"batchId": "b-1", "clientCorrelationId": "c-1", "message": "The Batch Aggregation API was complete with : %d"}"""
                        .formatted(completionRate)))));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            sendCallback | {} | {"clientCorrelationId": "c-1", "batchId": "b-1", "message": "The Batch Aggregation API was complete with : 50"
            sendCallback | {"registeringInstituteId": "SocialWelfare"} | {"requestId": "c-1", "batchId": "b-1", "TotalTransactions": 3, "failed": 1, \
            "completed": 2, "totalAmount": 21.50, "completed_amount": 14.50, "ongoing_amount": 0, "failed_amount": 7, "result_file": "r.csv", \
            "resultGeneratedAt": "2026-01-01", "note": "The Batch Aggregation API was complete with : 50"
            sendFailureCallback | {"registeringInstituteId": "SocialWelfare"} | {"requestId": "c-1", "batchId": "b-1", "TotalTransactions": 3, \
            "failed": 1, "completed": 2, "totalAmount": 21.50, "completed_amount": 14.50, "ongoing_amount": 0, "failed_amount": 7, \
            "result_file": "r.csv", "resultGeneratedAt": "2026-01-01", "note": "The batch failed"
            """)
    void theCallbackListsTheRejectedPayees(String step, String more, String body) {
        answer("POST", "/client", 200, "");

        completed(step, after(after(callback(OTHERS_URL + "/client"), variables(more)),
                Map.of("rejectedPayees", List.of(EARLIER_REJECTION), "batchFigures", variables("""
                        {"total": 3, "failed": 1, "completed": 2, "totalAmount": "21.50", "completedAmount": "14.50", "ongoingAmount": "0",
                         "failedAmount": "7", "resultFile": "r.csv", "resultGeneratedAt": "2026-01-01"}"""))));

        assertThat(sentToClient()).containsExactly("POST /client\n"
                + json(parsed(body + ", \"numberOfFailedCases\": 1, \"failedAccountLookups\": [" + json(EARLIER_REJECTION) + "]}")));
    }

    @Test
    void today_theCallbackDoesNotSayThatItIsJson() {
        answer("POST", "/client", 200, "");

        completed("sendCallback", callback(OTHERS_URL + "/client"));

        assertThat(OTHERS.getAllServeEvents().get(0).getRequest().containsHeader("Content-Type")).isFalse();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            500 | 0 | 1 | [40, 60]
            404 | 2 | 3 | [40, 60]
            500 | 3 | 3 | [60]
            302 | 0 | 1 | [40, 60]
            """)
    void aCallbackThatWasNotTakenIsCounted(int status, int earlier, int count, String phases) {
        OTHERS.stubFor(post(urlPathMatching("/client"))
                .willReturn(aResponse().withStatus(status).withHeader("Location", OTHERS_URL + "/elsewhere")));

        Map<String, Object> job = after(callback(OTHERS_URL + "/client"), Map.of("callbackRetryCount", earlier));
        completes("sendCallback", job, """
                {"callbackRetryCount": %d, "phases": %s, "responseCode": %d, "errorCode": %3$d,
                 "errorDescription": "Callback answered HTTP %3$d"}""".formatted(count, phases, status));

        assertThat(sent()).hasSize(1);
    }

    @Test
    void today_aCallbackWithoutAnAnswerIsNotCounted() {
        loseAnswer("POST", "/client");

        assertThat(completed("sendCallback", callback(OTHERS_URL + "/client"))).containsEntry("callbackRetryCount", 0)
                .containsEntry("responseCode", 0);
        assertThat(sent()).hasSize(1);
    }

    @Test
    void aBatchWithoutACallbackAddressNeedsNone() {
        completes("sendCallback", callback(null), """
                {"callbackSuccessful": true, "responseCode": 200, "callbackRetryCount": 1, "phases": [60]}""");
    }

    @Test
    void anAddressThatIsNotAllowedIsNotTriedAgain() {
        completes("sendCallback", callback("ftp://client.example/"), REFUSED_ADDRESS.formatted("the callback URL must be http or https"));
    }

    @Test
    void aCallbackWithoutItsLimitsStopsTheWorkflow() {
        Map<String, Object> job = callback(OTHERS_URL + "/client");
        job.remove("maxStatusRetry");

        assertStops(zeebe.run("sendCallback", job), "Missing job variable maxStatusRetry");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            BATCH_ACCOUNT_LOOKUP_FAILED | The batch failed: BATCH_ACCOUNT_LOOKUP_FAILED (the payees' accounts could not be looked up)
            500                         | The batch failed
            """, quoteCharacter = '`')
    void theClientHearsThatItsBatchFailed(String errorCode, String message) {
        answer("POST", "/client", 200, "");

        completes("sendFailureCallback", after(callback(OTHERS_URL + "/client"), Map.of("errorCode", errorCode)), """
                {"failureCallbackSent": true}""");

        assertThat(sentToClient()).containsExactly("""
                POST /client
                """ + json(Map.of("batchId", "b-1", "clientCorrelationId", "c-1", "message", message)));
    }

    @ParameterizedTest
    @CsvSource({ "/client, 500, Callback answered HTTP 500", "/client, 302, Callback answered HTTP 302",
            "ftp://client.example/, , Callback not sent: the callback URL must be http or https",
            ", , Callback not sent: no callback URL" })
    void aFailureCallbackThatWasNotTakenIsNotRepeated(String address, Integer status, String error) {
        if (status != null) {
            OTHERS.stubFor(post(urlPathMatching("/client"))
                    .willReturn(aResponse().withStatus(status).withHeader("Location", OTHERS_URL + "/elsewhere")));
        }
        Map<String, Object> job = callback(address != null && address.startsWith("/") ? OTHERS_URL + address : address);

        completes("sendFailureCallback", job, json(Map.of("failureCallbackSent", false, "failureCallbackError", error)));

        assertThat(sent()).hasSize(status == null ? 0 : 1);
    }

    @Test
    void today_aLostFailureCallbackNamesTheProgramsOwnClass() {
        loseAnswer("POST", "/client");

        completes("sendFailureCallback", callback(OTHERS_URL + "/client"), """
                {"failureCallbackSent": false, "failureCallbackError": "NoHttpResponseException"}""");
        assertThat(sent()).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            {"totalAmount": 14.5}                               | 14.5
            {"totalAmount": 14.5, "totalApprovedAmount": "7.10"} | 7.10
            """)
    void thePayersBankIsAskedForTheApprovedAmount(String amounts, String asked) {
        answer("POST", "/authorizer/batches/b-1", 202, "{}");
        Map<String, Object> job = after(authorization(), variables(amounts));

        Map<String, Object> completed = completed("authorization", job);

        Object key = completed.get("clientCorrelationId");
        assertThat(json(after(job, completed))).isEqualTo(json(after(job, variables("""
                {"approvedAmount": "%s", "clientCorrelationId": "%s", "authorizationAccepted": true}""".formatted(asked, key)))));
        assertThat(sent()).containsExactly("""
                POST /authorizer/batches/b-1?command=authorize
                content-type: application/json
                platform-tenantid: greenbank
                x-callbackurl: https://bulk.example/authorization/callback
                x-client-correlation-id: %s
                """.formatted(key) + json(parsed("""
                {"batchId": "b-1", "payerIdentifier": "27710101999", "payerIdentifierType": "MSISDN", "currency": "USD", "amount": "%s"}"""
                .formatted(asked))));
    }

    @ParameterizedTest
    @ValueSource(strings = { "400", "500", "none" })
    void aRefusedAuthorizationStopsTheWorkflowAfterTheLastTry(String answer) {
        answerOrNot("POST", "/authorizer/.*", answer);

        assertThat(zeebe.run("authorization", after(authorization(), Map.of("totalAmount", 7)), 1, 1).retriesLeft()).isZero();
        assertThat(sent()).hasSize(1);
    }

    @Test
    void anAuthorizationThatIsRedirectedIsNotAccepted() {
        OTHERS.stubFor(post(urlPathMatching("/authorizer/.*"))
                .willReturn(aResponse().withStatus(302).withHeader("Location", OTHERS_URL + "/elsewhere")));

        assertThat(completed("authorization", after(authorization(), Map.of("totalAmount", 7)))).containsEntry("authorizationAccepted",
                false);
        assertThat(sent()).hasSize(1);
    }

    @Test
    void aBatchWithSeveralPayersIsDeclinedWithoutAsking() {
        Map<String, Object> job = after(BATCH, Map.of("currency", "USD", "totalAmount", 7));

        Map<String, Object> completed = completed("authorization", job);

        String key = (String) completed.get("clientCorrelationId");
        assertThat(json(after(job, completed))).isEqualTo(json(after(job, variables("""
                {"approvedAmount": "7", "clientCorrelationId": "%s", "authorizationAccepted": false}""".formatted(key)))));
        assertThat(sent()).isEmpty();
        assertThat(zeebe.messages()).containsExactly(new Message("authorizationResponse", key, null, Duration.ofMinutes(5), variables("""
                {"authorizationSuccessful": false, "authorizationStatus": "N", "clientCorrelationId": "%s", "approvedAmount": 0,
                 "authorizationFailReason": "The batch has no single payer (its rows name more than one), so its payer's bank can't \
                authorize it"}""".formatted(key))));
    }

    @ParameterizedTest
    @CsvSource({ "partyLookup, partyLookupFailed", "approval, approvalFailed" })
    void aStepThatChecksNothingSaysItHasNotFailed(String step, String failed) {
        completes(step, BATCH, "{\"" + failed + "\": false}");
    }

    @StepsSwitched
    static class Switched extends BulkRecording {

        @ParameterizedTest
        @CsvSource({ "partyLookup, {}", "approval, {}", "authorization, {\"authorizationSuccessful\": true}" })
        void aStepThatIsSwitchedOffLetsTheBatchPass(String step, String added) {
            completes(step, BATCH, added);

            assertThat(sent()).isEmpty();
        }
    }

    @AsShipped
    static class Shipped extends BulkRecording {

        @Test
        void withoutAnAuthorizerTheWorkflowStopsAtOnce() {
            assertStops(zeebe.run("authorization", after(authorization(), Map.of("totalAmount", 7))), "No batch authorizer is configured "
                    + "(batch-authorization.contactpoint): set it, or turn authorization off (config.authorization.enabled)");
        }

        @Test
        void aLocalAddressGetsNoCallback() {
            completes("sendCallback", callback(OTHERS_URL + "/client"),
                    REFUSED_ADDRESS.formatted("the callback URL's host is a loopback, link-local or other local address"));

            assertThat(sent()).isEmpty();
        }
    }

    private static Map<String, Object> accountLookup(String type, String identifier, boolean requestToPay) {
        return Map.of("isRtpRequest", requestToPay, "tenantId", "greenbank", "transactionId", "t-1", "X-Registering-Institution-ID",
                "SocialWelfare", "channelRequest", TRANSFER.formatted(type, identifier, ""));
    }

    private Map<String, Object> failedBatchAccountLookup(String problem) {
        if (!"missing".equals(problem)) {
            bucket.put("b.csv", HEADER + row(0, "GSMA", "", ""));
        }
        breakStorage(problem);
        answerOrNot("POST", "/accountLookup", problem);
        return completedOnTheLastTry("batchAccountLookup", after(BATCH, Map.of("registeringInstituteId", "SocialWelfare")));
    }

    /** The workflow's variables after the step. Today it sets some of them by a command of its own. */
    private Map<String, Object> afterTheAnswer(Map<String, Object> job) {
        SetVariablesCommandStep1 command = zeebe.client().newSetVariablesCommand(1);
        clearInvocations(command);
        Map<String, Object> completed = completed(zeebe.run("batchAccountLookupCallback", job, 3, 1));
        Map<String, Object> after = new HashMap<>(job);
        mockingDetails(command).getInvocations().stream().filter(call -> "variables".equals(call.getMethod().getName()))
                .forEach(call -> after.putAll(variables(json(call.getArgument(0)))));
        after.putAll(completed);
        return after;
    }

    /** Account-mapper's answer when these payees have an account at bluebank. */
    private static String answerFor(String payees) {
        return Stream.ofNullable(payees).flatMap(all -> Stream.of(all.split(" ")))
                .map("""
                        {"payeeIdentity": "%s", "paymentModality": "01", "financialAddress": "acc-1", "bankingInstitutionCode": "bluebank"}"""::formatted)
                .collect(Collectors.joining(",", "{\"requestID\": \"1\", \"beneficiaryDTOList\": [", "]}"));
    }

    /** Whether the request says that it is JSON has a test of its own. */
    private static List<String> sentToClient() {
        return sent().stream().map(request -> request.replace("content-type: application/json\n", "")).toList();
    }

    private static void assertStops(Outcome outcome, String message) {
        assertThat(outcome.retriesLeft()).isZero();
        assertThat(outcome.message()).isEqualTo(message);
    }

    private static Map<String, Object> callback(String address) {
        Map<String, Object> job = after(BATCH, variables("""
                {"completionRate": 50, "completionThreshold": 95, "retry": 1, "maxStatusRetry": 10, "maxCallbackRetry": 3,
                 "callbackRetryCount": 0, "phases": [40, 60], "phaseCount": 2}"""));
        job.put("X-CallbackURL", address);
        return job;
    }

    private static Map<String, Object> authorization() {
        return after(BATCH, Map.of("payerIdentifier", "27710101999", "payerIdentifierType", "MSISDN", "currency", "USD"));
    }

    private static void answerToken() {
        answer("POST", "/ops/oauth/token", 200, "{\"access_token\": \"t-1\"}");
    }

    /** The summary, for a request that asks for JSON: ops-app would send XML otherwise. */
    private static void answerSummary(String status, String summary) {
        var request = get(urlPathMatching("/ops/api/v1/batch.*")).withHeader("Accept", containing("application/json"));
        OTHERS.stubFor("none".equals(status) ? request.willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE))
                : request.willReturn(aResponse().withStatus(Integer.parseInt(status))
                        .withHeader("Content-Type", "<html/>".equals(summary) ? "text/html" : "application/json").withBody(summary)));
    }

    private static void answerOrNot(String method, String path, String answer) {
        if ("500".equals(answer) || "400".equals(answer)) {
            answer(method, path, Integer.parseInt(answer), "{}");
        } else {
            loseAnswer(method, path);
        }
    }
}
