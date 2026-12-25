package org.mifos.processor.bulk.recording;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.verify;

import com.github.tomakehurst.wiremock.client.MappingBuilder;
import com.github.tomakehurst.wiremock.http.Fault;
import io.grpc.Status;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.WorkerHarness.Started;

/**
 * {@code initSubBatch}: what goes to channel for each row, and which sub-batches are handed over to a workflow instead.
 */
class SendingRowsTest extends BulkRecording {

    private static final Map<String, Object> JOB = variables("""
            {"filename": "b.csv", "batchId": "b-1", "requestId": "q-1", "purpose": "wages", "tenantId": "greenbank",
             "registeringInstituteId": "SocialWelfare", "subBatches": ["s.csv", "t.csv"], "initSuccessSubBatches": ["r.csv"],
             "initFailureSubBatches": ["q.csv"]}""");

    private static final String THREE_ROWS = HEADER + row(0, "GSMA", "", "") + row(1, "GSMA", "", "") + row(2, "GSMA", "", "");

    private static final String TRANSFER = """
            {"payer": {"partyIdInfo": {"partyIdType": "MSISDN", "partyIdentifier": "27710101999"}},
             "payee": {"partyIdInfo": {"partyIdType": "MSISDN", "partyIdentifier": "%s"}},
             "amount": {"amount": "%s", "currency": "USD"}, "note": "%s"%s}""";

    @ParameterizedTest
    @ValueSource(strings = { "MOJALOOP", "MASTERCARD_CBS", "mojaloop" })
    void eachRowIsATransferRequestToChannel(String mode) {
        bucket.put("s.csv",
                HEADER + "0,r-0,%s,MSISDN,27710101999,MSISDN,27710102990,100.10,USD,\"rent, \"\"März\"\"\",,,,bluebank,\n".formatted(mode)
                        + row(1, mode, "", ""));
        answer("POST", "/ch/channel/transfer", 200, "{}");

        completes("initSubBatch", JOB, """
                {"filename": "s.csv", "totalAmount": 107.1, "ongoingAmount": 107.1, "failedAmount": 0, "completedAmount": 0,
                 "resultFile": "Result_s.csv", "remainingSubBatch": 1, "subBatches": ["t.csv"],
                 "initSuccessSubBatches": ["r.csv", "s.csv"]}""");

        assertThat(sent()).containsExactly(
                request("/ch/channel/transfer", "b-1", "r-0", "bluebank",
                        TRANSFER.formatted("27710102990", "100.10", "rent, \\\"März\\\"", "")),
                request("/ch/channel/transfer", "b-1", "r-1", "", TRANSFER.formatted("27710102991", "7", "x", "")));
    }

    @Test
    void aGsmaRowIsAGsmaTransferRequest() throws IOException {
        bucket.put("s.csv", HEADER + row(0, "GSMA", "", "bluebank"));
        answer("POST", "/ch/channel/gsma/transfer", 200, "{}");

        completed("initSubBatch", JOB);

        assertThat(sent()).containsExactly(request("/ch/channel/gsma/transfer", "b-1", "r-0", "bluebank",
                Files.readString(Path.of("src/test/resources/recording/gsma-transfer.json"), StandardCharsets.UTF_8)));
    }

    @Test
    void rowsOfASubBatchCarryItsId() {
        bucket.put("s.csv", HEADER + row(1, "MOJALOOP", "sb-2", ""));
        answer("POST", "/ch/channel/transfer", 200, "{}");

        completed("initSubBatch", after(JOB, variables("""
                {"subBatchDetails": [{"requestFile": "t.csv", "subBatchId": "sb-1"}, {"requestFile": "s.csv", "subBatchId": "sb-2"}]}""")));

        assertThat(sent())
                .containsExactly(request("/ch/channel/transfer", "sb-2", "r-1", "", TRANSFER.formatted("27710102991", "7", "x", "")));
    }

    @Test
    void aBatchHandedToThisBankIsPaidRowByRow() {
        bucket.put("s.csv", HEADER + row(1, "CLOSEDLOOP", "", "bluebank"));
        answer("POST", "/ch/channel/transfer", 200, "{}");

        Map<String, Object> completed = completed("initSubBatch", after(JOB, Map.of("programBatchId", "p-1")));

        assertThat(completed).containsEntry("initSuccessSubBatches", List.of("r.csv", "s.csv"));
        assertThat(zeebe.started()).isEmpty();
        assertThat(sent()).containsExactly(request("/ch/channel/transfer", "b-1", "r-1", "greenbank",
                TRANSFER.formatted("27710102991", "7", "x",
                        ", \"extensionList\": {\"extension\": [{\"key\": \"paymentMode\", \"value\": \"CLOSEDLOOP\"}]}"))
                .replace("\n{", "\nx-program-batch-id: p-1\n{"));
    }

    @ParameterizedTest
    @CsvSource({ "200, true", "400, false", "404, false" })
    void aRefusedRowFailsTheSubBatchButNotTheRowsAfterIt(int status, boolean paid) {
        bucket.put("s.csv", THREE_ROWS);
        answerSecondRow(status);

        Map<String, Object> completed = completed("initSubBatch", JOB);

        assertListed(completed, paid);
        assertThat(sent()).hasSize(3);
    }

    /** With another answer than 200 or a refusal, nobody knows whether channel took the row. */
    @ParameterizedTest
    @ValueSource(ints = { 202, 409, 500 })
    void today_anUnclearAnswerFailsTheSubBatchAtOnce(int status) {
        bucket.put("s.csv", THREE_ROWS);
        answerSecondRow(status);

        assertListed(completed("initSubBatch", JOB), false);
        assertThat(sent()).hasSize(3);
    }

    @Test
    void today_theRowsAfterALostAnswerAreNotSent() {
        bucket.put("s.csv", THREE_ROWS);
        answer("POST", "/ch/channel/gsma/transfer", 200, "{}");
        OTHERS.stubFor(secondRow().willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));

        assertListed(completed("initSubBatch", JOB), false);
        assertThat(sent()).hasSize(2);
    }

    @Test
    void today_aRowWithoutARequestIdHasAnEmptyId() {
        bucket.put("s.csv", HEADER + row(1, "MOJALOOP", "", "").replace("r-1", ""));
        answer("POST", "/ch/channel/transfer", 200, "{}");

        completed("initSubBatch", JOB);

        assertThat(sent().get(0)).contains("x-correlationid: \n");
    }

    @Test
    void today_aPayeeNamedByAccountNumberIsSentAsAPhoneNumber() {
        bucket.put("s.csv", HEADER + row(1, "MOJALOOP", "", "").replace("MSISDN,27710102991", "ACCOUNT_ID,900001"));
        answer("POST", "/ch/channel/transfer", 200, "{}");

        completed("initSubBatch", JOB);

        assertThat(sent()).containsExactly(request("/ch/channel/transfer", "b-1", "r-1", "", TRANSFER.formatted("900001", "7", "x", "")));
    }

    @Test
    void rowsWithAnUnknownPaymentModeAreReportedAsFailed() {
        bucket.put("s.csv", HEADER + row(0, "CASH", "", "") + row(1, "GSMA", "", ""));

        Map<String, Object> completed = completed("initSubBatch", JOB);

        assertListed(completed, false);
        assertThat(sent()).isEmpty();
        assertThat(bucket.content("Result_s.csv").lines().skip(1)).hasSize(2)
                .allMatch(row -> row.contains(",Failed,404,\"Payment mode not configured\","));
    }

    /** The payee, the currency and the note are missing, and the payer's phone number is called an account number. */
    @Test
    void today_theReportOfUnpaidRowsHasGaps() {
        bucket.put("s.csv", HEADER + row(0, "CASH", "", "bluebank"));

        completed("initSubBatch", JOB);

        assertThat(bucket.content("Result_s.csv")).isEqualTo(
                """
                        id,request_id,payment_mode,payer_identifier_type,payer_identifier,payee_identifier_type,payee_identifier,amount,currency,note,\
                        program_shortcode,cycle,status,error_code,error_description,batch_id,payee_dfsp_id
                        0,r-0,CASH,accountNumber,27710101999,accountNumber,,7,,,,,Failed,404,"Payment mode not configured",,
                        """);
    }

    @Test
    void anSlcbSubBatchIsHandedToItsOwnWorkflow() {
        bucket.put("s.csv", HEADER + row(0, "SLCB", "", "bluebank"));

        assertListed(completed("initSubBatch", JOB), true);

        assertThat(sent()).isEmpty();
        assertHandedOver("bulk_connector_slcb-greenbank", after(JOB, variables("""
                {"filename": "s.csv", "paymentMode": "SLCB", "debulkingDfspid": "greenbank", "resultFile": "Result_s.csv",
                 "totalAmount": 7, "ongoingAmount": 7, "failedAmount": 0, "completedAmount": 0}""")));
    }

    @Test
    void aClosedLoopSubBatchIsHandedToThePayeesBank() {
        bucket.put("u_sub-batch-bluebank.csv", HEADER + row(0, "CLOSEDLOOP", "", "bluebank"));
        accountsAreActive();
        Map<String, Object> job = closedLoop("bluebank", Map.of());

        assertThat(completed("initSubBatch", job)).containsEntry("initSuccessSubBatches", List.of("r.csv", "u_sub-batch-bluebank.csv"));

        assertThat(sent()).containsExactly("""
                GET /bank/ams/accounts/MSISDN/27710102990/status
                platform-tenantid: bluebank
                """);
        assertHandedOver("bulk_connector_closedloop-greenbank", after(job, variables("""
                {"filename": "u_sub-batch-bluebank.csv", "paymentMode": "CLOSEDLOOP", "debulkingDfspid": "bluebank",
                 "payeeDfspId": "bluebank", "resultFile": "Result_u_sub-batch-bluebank.csv", "totalAmount": 7, "ongoingAmount": 7,
                 "failedAmount": 0, "completedAmount": 0}""")));
    }

    @Test
    void payeesWhoCannotBePaidAreLeftOutOfTheHandOver() {
        String subBatch = "u_sub-batch-greenbank.csv";
        bucket.put(subBatch, HEADER + row(0, "CLOSEDLOOP", "", "greenbank") + row(1, "CLOSEDLOOP", "", "greenbank")
                + row(2, "CLOSEDLOOP", "", "greenbank") + row(3, "CLOSEDLOOP", "", "greenbank"));
        accountsAreActive();
        answer("GET", "/bank/ams/accounts/MSISDN/27710102991/status", 404, "{\"errorDescription\": \"No account for MSISDN\"}");
        answer("GET", "/bank/ams/accounts/MSISDN/27710102992/status", 200, "{\"accountStatus\": \"savingsAccountStatusType.closed\"}");
        answer("GET", "/bank/ams/accounts/MSISDN/27710102993/status", 503, "");

        Map<String, Object> completed = completed("initSubBatch", closedLoop("greenbank",
                variables("{\"subBatchDetails\": [{\"requestFile\": \"%s\", \"subBatchId\": \"sb-1\"}]}".formatted(subBatch))));

        assertThat(json(completed.get("rejectedPayees"))).isEqualTo(json(parsed("""
                [{"instructionID": "r-1", "payeeFunctionalID": "27710102991", "reasonCode": "AC01", "amount": "7", "currency": "USD",
                  "failureReason": "The payee has no account at greenbank", "status": "RJCT", "subBatchId": "sb-1"},
                 {"instructionID": "r-2", "payeeFunctionalID": "27710102992", "reasonCode": "AC04", "amount": "7", "currency": "USD",
                  "failureReason": "The payee's account at greenbank is closed", "status": "RJCT", "subBatchId": "sb-1"}]""")));
        assertThat(bucket.content("checked_" + subBatch))
                .isEqualTo(HEADER + row(0, "CLOSEDLOOP", "", "greenbank") + row(3, "CLOSEDLOOP", "", "greenbank"));
        assertThat(zeebe.started().get(0).variables()).containsEntry("filename", "checked_" + subBatch).doesNotContainKey("rejectedPayees");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            greenbank | 6.99 | AM04 | Insufficient funds in the programme account at greenbank: 6.99 available, 7 needed
            bluebank  | 7    | AG01 | The programme SocialWelfare has no account at bluebank
            """)
    void aProgrammeThatCannotPayHandsNothingOver(String bank, String balance, String code, String reason) {
        bucket.put("u_sub-batch-" + bank + ".csv", HEADER + row(0, "CLOSEDLOOP", "", bank));
        accountsAreActive();
        answer("GET", "/bank/ams/accounts/MSISDN/0413509790/balance", 200,
                "{\"availableBalance\": \"%s\", \"currency\": \"USD\"}".formatted(balance));

        Map<String, Object> completed = completed("initSubBatch",
                closedLoop(bank, Map.of("registeringInstituteId", "greenbank", "programId", "SocialWelfare")));

        assertThat(zeebe.started()).isEmpty();
        assertThat(completed).containsEntry("initSuccessSubBatches", List.of("r.csv", "u_sub-batch-" + bank + ".csv"));
        assertThat(json(completed.get("rejectedPayees"))).contains("\"reasonCode\" : \"" + code + "\"", reason);
    }

    @ParameterizedTest
    @ValueSource(strings = { "SLCB", "CLOSEDLOOP" })
    void aHandOverThatDoesNotStartIsTriedOnce(String mode) {
        bucket.put("s.csv", HEADER + row(0, mode, "", ""));
        accountsAreActive();
        zeebe.failStarts(Status.Code.DEADLINE_EXCEEDED);
        clearInvocations(zeebe.client());

        assertListed(completed("initSubBatch", JOB), false);
        verify(zeebe.client()).newCreateInstanceCommand();
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aSubBatchThatCannotBeReadIsListedAsFailedOnTheLastTry(boolean unreachable) {
        bucket.failNext(unreachable ? 99 : 0);

        assertListed(completedOnTheLastTry("initSubBatch", JOB), false);
        assertThat(sent()).isEmpty();
    }

    @Test
    void withoutSubBatchesThereIsNothingToDo() {
        completes("initSubBatch", Map.of("batchId", "b-1"), """
                {"remainingSubBatch": 0, "subBatches": [], "initSuccessSubBatches": [], "initFailureSubBatches": []}""");
    }

    @Test
    void today_aBatchThatIsNotSplitIsNotPaid() {
        bucket.put("b.csv", THREE_ROWS);

        completed("initSubBatch", Map.of("batchId", "b-1", "filename", "b.csv", "tenantId", "greenbank", "splittingEnabled", false));

        assertThat(sent()).isEmpty();
    }

    @Test
    void aSubBatchHasTenMinutes() {
        assertThat(zeebe.timeout("initSubBatch")).isEqualTo(Duration.ofMinutes(10));
    }

    @AsShipped
    static class Shipped extends BulkRecording {

        @Test
        void aChannelWithoutASignedCertificateGetsNothing() {
            bucket.put("s.csv", THREE_ROWS);

            assertListed(completedOnTheLastTry("initSubBatch", JOB), false);
            assertThat(sent()).isEmpty();
        }
    }

    private static void assertListed(Map<String, Object> completed, boolean paid) {
        assertThat(completed).containsEntry("remainingSubBatch", 1).containsEntry("subBatches", List.of("t.csv"))
                .containsEntry("initSuccessSubBatches", paid ? List.of("r.csv", "s.csv") : List.of("r.csv"))
                .containsEntry("initFailureSubBatches", paid ? List.of("q.csv") : List.of("q.csv", "s.csv"));
    }

    private void assertHandedOver(String workflow, Map<String, Object> variables) {
        assertThat(zeebe.started()).hasSize(1);
        Started handOver = zeebe.started().get(0);
        assertThat(handOver.bpmnProcessId()).isEqualTo(workflow);
        assertThat(handOver.variables()).containsKey("originDate");
        assertThat(json(handOver.variables()))
                .isEqualTo(json(after(Map.of("originDate", handOver.variables().get("originDate")), variables)));
    }

    private static MappingBuilder secondRow() {
        return post(urlPathMatching("/ch/channel/gsma/transfer")).withHeader("X-CorrelationID", equalTo("r-1"));
    }

    private static void answerSecondRow(int status) {
        answer("POST", "/ch/channel/gsma/transfer", 200, "{}");
        OTHERS.stubFor(secondRow().willReturn(aResponse().withStatus(status)));
    }

    /** Sub-batches are named after the bank when the batch was split by the payees' banks. */
    private static Map<String, Object> closedLoop(String bank, Map<String, Object> more) {
        return after(after(JOB, Map.of("batchAccountLookup", true, "subBatches", List.of("u_sub-batch-" + bank + ".csv", "t.csv"))), more);
    }

    private static void accountsAreActive() {
        answer("GET", "/bank/ams/accounts/.*/status", 200, "{\"accountStatus\": \"savingsAccountStatusType.active\"}");
    }

    private static String request(String path, String batchId, String requestId, String payeeBank, String body) {
        return """
                POST %s
                content-type: application/json
                platform-tenantid: greenbank
                x-batchid: %s
                x-correlationid: %s
                x-payeedfsp-id: %s
                %s""".formatted(path, batchId, requestId, payeeBank, json(parsed(body)));
    }
}
