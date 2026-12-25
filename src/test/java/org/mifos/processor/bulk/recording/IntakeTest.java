package org.mifos.processor.bulk.recording;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.grpc.Status;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.WorkerHarness.Message;
import org.mifos.connector.common.worker.WorkerHarness.Started;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

/** The service's own endpoints: the answer, the workflow started and the file in the bucket. */
class IntakeTest extends BulkRecording {

    private static final String COLUMNS = "id,request_id,payment_mode,payer_identifier_type,payer_identifier,payee_identifier_type,"
            + "payee_identifier,amount,currency,note\n";
    private static final String FILE = COLUMNS + "0,r-0,GSMA,MSISDN,+27710101999,MSISDN,27710102990,100.10,USD,rent\n"
            + "1,r-1,MOJALOOP,MSISDN,+27710101999,MSISDN,27710102991,7,USD,food\n";

    private static final Map<String, String> HEADERS = Map.of("X-CorrelationID", "c-1", "purpose", "wages", "Type", "csv", "filename",
            "b.csv", "Platform-TenantId", "greenbank");

    private static final String ACCEPTED = """
            202 application/json
            {"PollingPath": "/batch/Summary/id-1", "SuggestedCallbackSeconds": "120"}""";

    private static final Map<String, Object> STARTED = variables("""
            {"batchId": "id-1", "filename": "id-2_b.csv", "transactionId": "id-3", "requestId": "c-1", "clientCorrelationId": "c-1",
             "purpose": "wages", "tenantId": "greenbank", "currency": "USD", "totalAmount": "107.10", "payerIdentifierType": "MSISDN",
             "payerIdentifier": "+27710101999", "registeringInstituteId": null, "programId": null, "programName": null,
             "programBatchId": null, "payeeDfspId": null, "X-CallbackURL": null, "note": null, "channelRequest": "",
             "phases": [20, 40, 60, 80, 100], "phaseCount": 5, "maxStatusRetry": 10, "maxCallbackRetry": 3,
             "completionThreshold": 95, "thresholdDelay": "PT30S", "isFileValid": true, "isNotificationsSuccessEnabled": false,
             "isNotificationsFailureEnabled": false, "partyLookupEnabled": true, "approvalEnabled": true, "authorizationEnabled": true,
             "orderingEnabled": true, "splittingEnabled": true, "deduplicationEnabled": true, "batchAggregateEnabled": true,
             "formattingEnabled": false, "mergeEnabled": false, "completionThresholdCheckEnabled": false}""");

    @Test
    void aFileStartsABatch() {
        ResponseEntity<String> answer = upload("/batchtransactions", HEADERS, "b.csv", FILE);

        assertAnswer(answer, ACCEPTED);
        assertStarted("bulk_processor-greenbank", STARTED);
        assertThat(variables(answer.getBody())).containsEntry("PollingPath",
                "/batch/Summary/" + zeebe.started().get(0).variables().get("batchId"));
        assertThat(uploaded()).isEqualTo(FILE);
    }

    @Test
    void today_theHeaderWithThePayeesBankIsIgnored() {
        upload("/batchtransactions", with(HEADERS, Map.of("payeeDfspId", "bluebank")), "b.csv", FILE);

        assertThat(zeebe.started().get(0).variables()).containsEntry("payeeDfspId", null);
    }

    @Test
    void aProgrammePaysForItsBatch() {
        assertAnswer(upload("/batchtransactions", with(HEADERS, Map.of("X-Registering-Institution-ID", "greenbank", "X-Program-ID",
                "SocialWelfare", "X-CallbackURL", "https://client.example/done")), "b.csv", FILE), ACCEPTED);

        assertStarted("bulk_processor_account_lookup-greenbank", after(STARTED, variables("""
                {"registeringInstituteId": "greenbank", "programId": "SocialWelfare", "programName": "Social Welfare",
                 "payerIdentifier": "0413509790", "X-CallbackURL": "https://client.example/done"}""")));
        assertThat(uploaded()).isEqualTo(HEADER + """
                0,r-0,GSMA,MSISDN,0413509790,MSISDN,27710102990,100.10,USD,rent,,,,,
                1,r-1,MOJALOOP,MSISDN,0413509790,MSISDN,27710102991,7,USD,food,,,,,
                """);
    }

    @Test
    void rowsThatCannotBePaidAreLeftOut() {
        assertAnswer(upload("/batchtransactions", HEADERS, "b.csv", FILE.replace(",7,", ",seven,")), ACCEPTED);

        assertStarted("bulk_processor-greenbank", after(STARTED, variables("""
                {"totalAmount": "100.10", "rejectedPayees": [{"instructionID": "r-1", "payeeFunctionalID": "27710102991",
                  "status": "RJCT", "reasonCode": "AM12", "failureReason": "Amount 'seven' is not a decimal number", "amount": "seven",
                  "currency": "USD"}]}""")));
        assertThat(uploaded()).isEqualTo(HEADER + "0,r-0,GSMA,MSISDN,\"+27710101999\",MSISDN,27710102990,100.10,USD,rent,,,,,\n");
    }

    @Test
    void today_aCommaInANoteMarksTheBatchAsInvalid() {
        upload("/batchtransactions", HEADERS, "b.csv", FILE.replace("rent", "\"rent, May\""));

        assertThat(zeebe.started().get(0).variables()).containsEntry("note", "Invalid data in file data processing stopped");
    }

    @Test
    void today_anInstitutionIsServedByGreenbankOnly() {
        upload("/batchtransactions", with(HEADERS, Map.of("Platform-TenantId", "bluebank", "X-Registering-Institution-ID", "greenbank")),
                "b.csv", FILE);

        assertThat(zeebe.started()).extracting(Started::bpmnProcessId).containsExactly("default");
    }

    @Test
    void aRepeatedHandOffGetsTheFirstAnswer() {
        // the service remembers it, so each run needs another one
        String id = "c-" + System.nanoTime();
        Map<String, String> headers = with(HEADERS, Map.of("X-CorrelationID", id, "X-Program-Batch-ID", "p-1", "X-Program-Institution-ID",
                "greenbank", "X-Program-ID", "SocialWelfare"));

        ResponseEntity<String> first = upload("/batchtransactions", headers, "b.csv", FILE);
        ResponseEntity<String> second = upload("/batchtransactions", headers, "b.csv", FILE);

        assertAnswer(first, ACCEPTED);
        assertThat(second.getBody()).isEqualTo(first.getBody());
        assertStarted("bulk_processor-greenbank", after(STARTED, variables("""
                {"requestId": "%1$s", "clientCorrelationId": "%1$s", "programBatchId": "p-1", "programId": "SocialWelfare",
                 "programName": "Social Welfare", "payerIdentifier": "0413509790"}""".formatted(id))));
        assertThat(bucket.names()).hasSize(2).anyMatch(name -> name.matches("handoff-[0-9a-f]{64}\\.json"));
    }

    @Test
    void theOldUploadStartsTheSameBatch() {
        assertAnswer(upload("/bulk/transfer/c-1/x.csv", Map.of("Platform-TenantId", "greenbank"), "b.csv", FILE), ACCEPTED);

        assertStarted("bulk_processor-greenbank", after(STARTED, Map.of("purpose", "test payment")));
        assertThat(uploaded()).isEqualTo(FILE);
    }

    private static final String ROWS = """
            [{"requestId": "r-0", "paymentMode": "GSMA", "amount": "100.10", "currency": "USD", "descriptionText": "rent",
              "debitParty": [{"key": "MSISDN", "value": "+27710101999"}], "creditParty": [{"key": "MSISDN", "value": "27710102990"}]}]""";

    /** The file it makes of them has more columns than csv.columnNames allows. */
    @Test
    void today_rowsSentAsJsonAreRefused() {
        assertAnswer(post("/batchtransactions", with(HEADERS, Map.of("Type", "raw")), ROWS),
                """
                        400 application/json
                        {"Error Information: ": "Invalid file structure",
                         "Error Description : ": "The file uploaded contains wrong structure. Please upload correct file columns and try again."}""");

        assertThat(zeebe.started()).isEmpty();
        assertThat(bucket.names()).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(value = Status.Code.class, names = { "NOT_FOUND", "DEADLINE_EXCEEDED" })
    void aBatchThatZeebeDoesNotStartIsRefused(Status.Code code) {
        zeebe.failStarts(code);

        assertAnswer(upload("/batchtransactions", HEADERS, "b.csv", FILE), """
                412 application/json
                {"responseCode": "01", "responseDescription": "Process definition not found"}""");
    }

    private static final String NOT_STARTED = """
            500 application/json
            {"errorInformation": "Batch not started", "errorDescription": "The batch could not be started; nothing was queued",
             "errorCode": 500}""";

    @Test
    void aFileThatCannotBeStoredStartsNothing() {
        bucket.failNext(99);

        assertAnswer(upload("/batchtransactions", HEADERS, "b.csv", FILE), NOT_STARTED);

        assertThat(zeebe.started()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            Platform-TenantId | otherbank             | Invalid tenant        | Missing or unknown Platform-TenantId
            X-CallbackURL     | ftp://client.example/ | Invalid X-CallbackURL | the callback URL must be http or https
            Type     | raw | Type mismatch                    | The value of the header "Type" doesn't match with the request content-type
            Type     | xml | Invalid TYPE header value passed | The value of the header "Type" can be "[raw,csv]" but is xml
            filename |     | Header can't be empty            | If the request is of type csv, the header "filename"can't be empty
            """, quoteCharacter = '`')
    void aRequestWithAWrongHeaderIsRefused(String header, String value, String information, String description) {
        assertAnswer(upload("/batchtransactions", with(HEADERS, Map.of(header, value == null ? "" : value)), "b.csv", FILE), """
                400 application/json
                {"errorCode": 400, "errorInformation": "%s", "errorDescription": "%s"}""".formatted(information,
                description.replace("\"", "\\\"")));

        assertThat(bucket.names()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            b.txt | id | id | Broken file | The file uploaded is broken as it has a different extension. Please upload a csv file and try again.
            b.csv | note | memo | Invalid file structure | The file uploaded contains wrong structure. Please upload correct file columns \
            and try again.
            b.csv | 7,USD | 7,EUR | Mixed currencies | The file has amounts in more than one currency (EUR, USD). A batch must be in one \
            currency: send one file per currency.
            b.csv | USD | XYZ | No valid rows | Every row failed the checks: r-0 AM11 (Currency 'XYZ' is not an ISO 4217 code); \
            r-1 AM11 (Currency 'XYZ' is not an ISO 4217 code);
            """, quoteCharacter = '`')
    void aFileThatCannotBeUsedIsRefused(String name, String replaced, String by, String information, String description) {
        assertAnswer(upload("/batchtransactions", HEADERS, name, FILE.replace(replaced, by)), """
                400 application/json
                {"Error Information: ": "%s", "Error Description : ": "%s"}""".formatted(information, description));

        assertThat(zeebe.started()).isEmpty();
        assertThat(bucket.names()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            /batchtransactions       | 0      | {"errorCode": 400, "errorInformation": "No file data", \
            "errorDescription": "No file was uploaded with the request"}
            /bulk/transfer/c-1/x.csv | 0      | {"errorCode": 400, "errorInformation": "File not uploaded", \
            "errorDescription": "No CSV file was uploaded in the \\"data\\" part"}
            /batchtransactions       | 100001 | {"Error Information: ": "File too big", \
            "Error Description : ": "The file uploaded is too big. Please upload a file and try again."}
            """, quoteCharacter = '`')
    void anEmptyOrTooBigFileIsRefused(String path, int bytes, String answer) {
        assertAnswer(upload(path, HEADERS, "b.csv", (FILE + "x".repeat(100_000)).substring(0, bytes)), "400 application/json\n" + answer);
    }

    @ParameterizedTest
    @ValueSource(strings = { "filename", "X-CorrelationID" })
    void today_anUploadWithoutOneOfTheseHeadersIsAnError(String header) {
        Map<String, String> headers = new HashMap<>(HEADERS);
        headers.remove(header);

        assertThat(upload("/batchtransactions", headers, "b.csv", FILE).getStatusCode().value()).isEqualTo(500);
    }

    @ParameterizedTest
    @CsvSource({ "/batchtransactions, 500", "/authorization/callback, 500", "/batchtransactions/validation, 400" })
    void today_brokenJsonIsOnlyRefusedByTheValidation(String path, int status) {
        assertThat(post(path, with(HEADERS, Map.of("Type", "raw")), "{").getStatusCode().value()).isEqualTo(status);

        assertThat(zeebe.started()).isEmpty();
        assertThat(zeebe.messages()).isEmpty();
    }

    @Test
    void anExecutionUpdateIsOnlyAcknowledged() {
        HttpHeaders headers = new HttpHeaders();
        HEADERS.forEach(headers::set);
        headers.setContentType(MediaType.APPLICATION_FORM_URLENCODED);
        MultiValueMap<String, String> form = new LinkedMultiValueMap<>(Map.of("status", List.of("COMPLETED"), "transactionId",
                List.of("t-1"), "batchId", List.of("b-1"), "subBatchId", List.of("sb-1")));

        assertAnswer(service.postForEntity("/batchtransactions/execution", new HttpEntity<>(form, headers), String.class), """
                200 application/json
                {"message": "Batch execution update received successfully", "requestId": "c-1", "batchId": "b-1", "transactionId": "t-1",
                 "status": "ACCEPTED"}""");
    }

    @Test
    void validationListsTheRowsThatCouldNotBePaid() {
        answer("GET", "/beneficiaries/.*", 200, "{\"bankingInstitutionCode\": \"bluebank\"}");
        answer("GET", "/beneficiaries/27710102991", 404, "{}");
        answer("GET", "/bank/ams/accounts/.*/status", 200, "{\"accountStatus\": \"savingsAccountStatusType.closed\"}");

        assertAnswer(
                upload("/batchtransactions/validation", with(HEADERS, Map.of("X-Registering-Institution-ID", "greenbank")), "b.csv",
                        FILE + "2,r-2,CLOSEDLOOP,MSISDN,+27710101999,MSISDN,27710102992,7,USD,x\n3,r-3,CASH,MSISDN,1,MSISDN,2,7,USD,x\n"),
                """
                        200 application/json
                        {"clientCorrelationId": "c-1", "numberOfInstructions": 4, "numberOfFailedCases": 3, "numberOfUncheckedCases": 1,
                         "failedInstructions": [
                          {"instructionID": "r-3", "payeeFunctionalID": "2", "reasonCode": "AG03", "status": "RJCT", "amount": "7",
                           "currency": "USD", "failureReason": "Payment mode 'CASH' is not supported"},
                          {"instructionID": "r-1", "payeeFunctionalID": "27710102991", "reasonCode": "AC03", "status": "RJCT",
                           "amount": "7", "currency": "USD", "failureReason": "The payee is not registered in the account mapper"},
                          {"instructionID": "r-2", "payeeFunctionalID": "27710102992", "reasonCode": "AC04", "status": "RJCT",
                           "amount": "7", "currency": "USD", "failureReason": "The payee's account at bluebank is closed"}]}""");

        assertThat(sent()).containsExactly("""
                GET /beneficiaries/27710102990
                x-registering-institution-id: greenbank
                """, """
                GET /beneficiaries/27710102991
                x-registering-institution-id: greenbank
                """, """
                GET /beneficiaries/27710102992
                x-registering-institution-id: greenbank
                """, """
                GET /bank/ams/accounts/MSISDN/27710102992/status
                platform-tenantid: bluebank
                """);
        assertThat(zeebe.started()).isEmpty();
    }

    @Test
    void validationSendsTheResultToTheCallbackAddress() {
        answer("POST", "/client", 200, "");

        assertAnswer(post("/batchtransactions/validation", with(HEADERS, Map.of("X-CallbackURL", OTHERS_URL + "/client")), ROWS), """
                202 application/json
                {"clientCorrelationId": "c-1", "status": "ACCEPTED"}""");

        await().untilAsserted(() -> assertThat(sent()).containsExactly("""
                POST /client
                content-type: application/json
                """ + json(parsed("""
                {"clientCorrelationId": "c-1", "numberOfInstructions": 1, "numberOfFailedCases": 0, "numberOfUncheckedCases": 1,
                 "failedInstructions": []}"""))));
    }

    @Test
    void validationNeedsAKnownTenant() {
        assertAnswer(post("/batchtransactions/validation", with(HEADERS, Map.of("Platform-TenantId", "otherbank")), ROWS), """
                400 application/json
                {"errorInformation": "Invalid prepayment validation request",
                 "errorDescription": "Missing or unknown Platform-TenantId"}""");
    }

    @Test
    void simulateSaysYes() {
        assertAnswer(post("/simulate", HEADERS, "{}"), "200 null");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', textBlock = """
            Y | {"authorizationSuccessful": true, "authorizationStatus": "Y", "authorizationFailReason": "x", "clientCorrelationId": "7"}
            N | {"authorizationSuccessful": false, "authorizationStatus": "N", "authorizationFailReason": "x", "clientCorrelationId": "7", \
            "approvedAmount": 0}
            """)
    void theBanksAnswerGoesToTheWaitingWorkflowTwice(String status, String variables) {
        assertAnswer(post("/authorization/callback", Map.of(), """
                {"clientCorrelationId": "7", "status": "%s", "reason": "x"}""".formatted(status)), "200 null");

        Message message = new Message("authorizationResponse", "7", null, Duration.ofSeconds(500), variables(variables));
        assertThat(zeebe.messages()).containsExactly(message, message);
    }

    @Test
    void today_theBankIsNotToldThatItsAnswerWasLost() {
        zeebe.failMessages(Status.Code.UNAVAILABLE);

        assertAnswer(post("/authorization/callback", Map.of(), """
                {"clientCorrelationId": "7", "status": "Y"}"""), "200 null");
    }

    @ParameterizedTest
    @ValueSource(strings = { "liveness", "readiness" })
    void theHealthChecksAreOnTheSamePort(String check) {
        assertAnswer(service.getForEntity("/actuator/health/" + check, String.class), """
                200 application/json
                {"status": "UP"}""");
    }

    @StepsSwitched
    static class Switched extends BulkRecording {

        @Test
        void theWorkflowIsToldWhichStepsAreOff() {
            upload("/batchtransactions", HEADERS, "b.csv", FILE);

            assertThat(zeebe.started().get(0).variables()).containsAllEntriesOf(variables("""
                    {"partyLookupEnabled": false, "approvalEnabled": false, "authorizationEnabled": false, "orderingEnabled": false,
                     "splittingEnabled": false, "deduplicationEnabled": false, "batchAggregateEnabled": false, "formattingEnabled": true,
                     "mergeEnabled": true}"""));
        }
    }

    @AsShipped
    static class Shipped extends BulkRecording {

        @Test
        void aBatchCanNeedAnAuthorizationButNoApproval() {
            upload("/batchtransactions", HEADERS, "b.csv", FILE);

            assertThat(zeebe.started().get(0).variables()).containsEntry("authorizationEnabled", true).containsEntry("approvalEnabled",
                    false);
        }
    }

    private ResponseEntity<String> post(String path, Map<String, String> headers, String body) {
        HttpHeaders sent = new HttpHeaders();
        headers.forEach(sent::set);
        sent.setContentType(MediaType.APPLICATION_JSON);
        return service.postForEntity(path, new HttpEntity<>(body, sent), String.class);
    }

    /** Status, Content-Type and body, with IDs numbered. The keys of a JSON body are sorted. */
    private static void assertAnswer(ResponseEntity<String> answer, String expected) {
        MediaType type = answer.getHeaders().getContentType();
        assertThat(answer.getStatusCode().value() + " " + (type == null ? null : type.getType() + "/" + type.getSubtype())
                + (answer.getBody() == null ? "" : "\n" + numbered(json(parsed(answer.getBody())))))
                .isEqualTo(expected.contains("\n")
                        ? expected.substring(0, expected.indexOf('\n') + 1) + json(parsed(expected.substring(expected.indexOf('\n'))))
                        : expected);
    }

    private void assertStarted(String workflow, Map<String, Object> variables) {
        assertThat(zeebe.started()).hasSize(1);
        assertThat(zeebe.started().get(0).bpmnProcessId()).isEqualTo(workflow);
        Map<String, Object> started = new HashMap<>(zeebe.started().get(0).variables());
        assertThat(started.remove("originDate")).isNotNull();
        // without the part that leads to the uploaded file, see BulkRecording
        String filename = ((String) started.get("filename")).replaceFirst("^(\\.\\./)+.*/", "");
        assertThat(bucket.names()).contains(filename);
        started.put("filename", filename);
        assertThat(numbered(json(started))).isEqualTo(json(variables));
    }

    /** The one file in the bucket besides a hand-off's record. */
    private String uploaded() {
        List<String> files = bucket.names().stream().filter(name -> name.endsWith("b.csv")).toList();
        assertThat(files).hasSize(1);
        return bucket.content(files.get(0));
    }

    private static Map<String, String> with(Map<String, String> headers, Map<String, String> more) {
        Map<String, String> all = new HashMap<>(headers);
        all.putAll(more);
        return all;
    }
}
