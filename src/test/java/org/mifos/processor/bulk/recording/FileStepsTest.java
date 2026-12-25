package org.mifos.processor.bulk.recording;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Ordering, formatting, splitting, removing duplicates and merging: the workflow's variables and the files in the
 * bucket.
 */
class FileStepsTest extends BulkRecording {

    private static final Map<String, Object> JOB = Map.of("filename", "b.csv", "batchId", "b-1", "tenantId", "greenbank");

    private static final String SUB_BATCH = """
            {"requestFile": "%s", "subBatchId": "%s", "paymentMode": "%s", "totalTransactions": %d, "ongoing": %4$d, "totalAmount": %d,
             "ongoingAmount": %5$d, "batchId": "b-1", "requestId": "q-1", "correlationId": "c-1", "payerFsp": "27710101999",
             "registeringInstitutionId": "SocialWelfare", "failed": 0, "completed": 0, "failedAmount": 0, "completedAmount": 0,
             "approvedAmount": 0, "approvedCount": 0, "resultFile": null, "note": null, "workflowKey": null,
             "workflowInstanceKey": null, "resultGeneratedAt": null, "completedAt": null}""";

    @Test
    void orderingPutsTheRowsOfOnePayerTogether() {
        bucket.put("b.csv",
                """
                        request_id,id,payment_mode,payer_identifier_type,payer_identifier,payee_identifier_type,payee_identifier,amount,currency,note
                        r-0,0,MOJALOOP,MSISDN,+27710101999,MSISDN,+27710102990,100.10,USD,"rent, ""May"\""
                        r-1,1,GSMA,MSISDN,27710101998,ACCOUNT_ID,900001,7,USD,
                        r-2,2,MOJALOOP,MSISDN,+27710101999,MSISDN,27710102992,1e2,JPY,x
                        """);

        completes("ordering", JOB, """
                {"orderingFailed": false, "orderedBy": "payerIdentifier"}""");

        assertThat(bucket.content("b.csv")).isEqualTo(HEADER + """
                0,r-0,MOJALOOP,MSISDN,"+27710101999",MSISDN,"+27710102990",100.10,USD,"rent, ""May""\",,,,,
                2,r-2,MOJALOOP,MSISDN,"+27710101999",MSISDN,27710102992,1e2,JPY,x,,,,,
                1,r-1,GSMA,MSISDN,27710101998,ACCOUNT_ID,900001,7,USD,,,,,,
                """);
        assertThat(bucket.names()).containsExactly("b.csv");
    }

    @Test
    void formattingLeavesTheFileAlone() {
        completes("formatting", JOB, """
                {"formattingFailed": false, "formattingStandard": "DEFAULT"}""");

        assertThat(bucket.names()).isEmpty();
    }

    @Test
    void splittingDescribesEachSubBatch() {
        Map<String, Object> job = after(JOB, Map.of("requestId", "q-1", "clientCorrelationId", "c-1", "payerIdentifier", "27710101999",
                "registeringInstituteId", "SocialWelfare"));
        bucket.put("b.csv", HEADER + row(0, "GSMA", "", "") + row(1, "MOJALOOP", "", "bluebank") + row(2, "gsma", "", ""));

        Map<String, Object> after = after(job, completed("splitting", job));

        details(after).forEach(details -> assertThat(details.remove("startedAt")).isNotNull());
        assertThat(numbered(json(after) + "\n" + contents(subBatches(after)) + bucket.content("b.csv"))).isEqualTo(json(after(job,
                variables("""
                        {"splittingFailed": false, "subBatchCreated": true, "initSuccessSubBatches": [], "initFailureSubBatches": [],
                         "subBatches": ["id-1_sub-batch-1.csv", "id-3_sub-batch-2.csv"], "subBatchDetails": [%s, %s]}""".formatted(
                        SUB_BATCH.formatted("id-1_sub-batch-1.csv", "id-2", "GSMA", 2, 14),
                        SUB_BATCH.formatted("id-3_sub-batch-2.csv", "id-4", "MOJALOOP", 1, 7)))))
                + "\nid-1_sub-batch-1.csv\n" + HEADER + row(0, "GSMA", "\"id-2\"", "") + row(2, "gsma", "\"id-2\"", "")
                + "id-3_sub-batch-2.csv\n" + HEADER + row(1, "MOJALOOP", "\"id-4\"", "bluebank") + HEADER + row(0, "GSMA", "\"id-2\"", "")
                + row(1, "MOJALOOP", "\"id-4\"", "bluebank") + row(2, "gsma", "\"id-2\"", ""));
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            six rows of one mode           | GSMA GSMA GSMA GSMA GSMA GSMA             | false | 1: 0 1 2 3 4, 2: 5
            two modes                      | GSMA MOJALOOP GSMA                        | false | 1: 0 2, 2: 1
            two banks, one with two modes  | GSMA/a MOJALOOP/b MOJALOOP/a GSMA/a       | true  | a: 0 3, b: 1, a: 2
            one bank                       | GSMA/a GSMA/a                             | true  | a: 0 1
            """)
    void splittingPutsRowsInSubBatches(String name, String rows, boolean batchAccountLookup, String expected) {
        String file = HEADER;
        int id = 0;
        for (String row : rows.split(" ")) {
            String[] modeAndBank = (row + "/").split("/", -1);
            file += row(id++, modeAndBank[0], "", modeAndBank[1]);
        }
        bucket.put("b.csv", file);

        Map<String, Object> completed = completed("splitting", after(JOB, Map.of("batchAccountLookup", batchAccountLookup)));

        List<String> subBatches = subBatches(completed);
        String found = subBatches.stream()
                .map(subBatch -> subBatch.replaceAll(".*_sub-batch-(.*)\\.csv", "$1") + ":"
                        + rows(subBatch).stream().map(row -> " " + row.split(",")[0]).reduce("", String::concat))
                .reduce((some, more) -> some + ", " + more).orElseThrow();
        assertThat(found).isEqualTo(expected);
        assertThat(details(completed)).extracting(details -> details.get("requestFile")).containsExactlyElementsOf(subBatches);
        assertThat(details(completed)).allSatisfy(details -> assertThat(rows((String) details.get("requestFile")))
                .allMatch(row -> row.contains((String) details.get("subBatchId"))));
        assertThat(rows("b.csv"))
                .containsExactlyElementsOf(subBatches.stream().flatMap(subBatch -> rows(subBatch).stream()).sorted().toList());
        assertThat(bucket.names()).hasSize(subBatches.size() + 1);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            5 | false | {"splittingFailed": false, "subBatchCreated": false, "subBatches": ["b.csv"], "subBatchDetails": [], "initSuccessSubBatches": [], \
                        "initFailureSubBatches": []}
            0 | false | {"splittingFailed": false, "subBatchCreated": false, "subBatches": ["b.csv"], "subBatchDetails": [], "initSuccessSubBatches": [], \
                        "initFailureSubBatches": []}
            0 | true  | {"splittingFailed": false, "subBatchCreated": true, "subBatches": [], "subBatchDetails": [], "initSuccessSubBatches": [], \
                        "initFailureSubBatches": []}
            """)
    void aSmallBatchOfOneModeIsNotSplit(int rows, boolean batchAccountLookup, String added) {
        String file = HEADER + IntStream.range(0, rows).mapToObj(id -> row(id, "GSMA", "", "")).collect(Collectors.joining());
        bucket.put("b.csv", file);
        Map<String, Object> job = after(JOB, Map.of("batchAccountLookup", batchAccountLookup));

        completes("splitting", job, added);

        assertThat(bucket.content("b.csv")).isEqualTo(file);
        assertThat(bucket.names()).containsExactly("b.csv");
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void deduplicateMovesTheSecondPaymentOfTheSameAmountToTheSamePayee(boolean deduplicationEnabled) {
        String first = "0,r-0,GSMA,MSISDN,27710101999,MSISDN,27710102990,7,USD,x,,,,,\n";
        String otherAmount = "2,r-2,GSMA,MSISDN,27710101999,MSISDN,27710102990,7.0,USD,x,,,,,\n";
        bucket.put("b.csv", HEADER + first + "1,r-1,MOJALOOP,MSISDN,27710101998,MSISDN,27710102990,7,USD,y,,,,,\n" + otherAmount);

        completes("deduplicate", after(JOB, Map.of("deduplicationEnabled", deduplicationEnabled)), """
                {"deduplicationFailed": false, "duplicateTransactionCount": 1, "failedTransactionFile": "duplicate_transaction_b.csv"}""");

        assertThat(bucket.content("b.csv")).isEqualTo(HEADER + first + otherAmount);
        assertThat(bucket.content("duplicate_transaction_b.csv"))
                .isEqualTo(HEADER + "1,r-1,MOJALOOP,MSISDN,27710101998,MSISDN,27710102990,7,USD,\"Duplicate transaction.\",,,,,\n");
    }

    @Test
    void today_deduplicateReportsNoDuplicatesInASecondRun() {
        bucket.put("b.csv", HEADER + row(0, "GSMA", "", "") + row(0, "MOJALOOP", "", ""));
        Map<String, Object> job = after(JOB, Map.of("deduplicationEnabled", true));

        assertThat(completed("deduplicate", job)).containsEntry("duplicateTransactionCount", 1);
        assertThat(completed("deduplicate", job)).containsEntry("duplicateTransactionCount", 0).doesNotContainKey("failedTransactionFile");
    }

    @Test
    void deduplicateLeavesAFileWithoutDuplicatesAlone() {
        String file = "id,request_id,payment_mode,amount\n0,r-0,GSMA,7\n";
        bucket.put("b.csv", file);

        completes("deduplicate", after(JOB, Map.of("deduplicationEnabled", true)), """
                {"deduplicationFailed": false, "duplicateTransactionCount": 0}""");

        assertThat(bucket.content("b.csv")).isEqualTo(file);
        assertThat(bucket.names()).containsExactly("b.csv");
    }

    @Test
    void mergingNothingEndsTheMerge() {
        completes("mergeSubBatch", merge(List.of("s.csv"), List.of("f.csv"), List.of("s.csv", "f.csv")), """
                {"mergeFailed": false, "mergeCompleted": true, "mergeIteration": 2, "mergeFiles": [],
                 "initSuccessSubBatches": ["Result_s.csv"], "initFailureSubBatches": ["Result_f.csv"]}""");
    }

    @Test
    void mergingOneFileMakesItTheResult() {
        bucket.put("Result_f.csv", "h\nf\n");

        completes("mergeSubBatch", merge(List.of("s.csv"), List.of("f.csv"), List.of()), """
                {"mergeFailed": false, "mergeCompleted": true, "mergeIteration": 2, "mergeFiles": ["Result_f.csv"],
                 "initSuccessSubBatches": ["Result_s.csv"], "initFailureSubBatches": ["Result_f.csv"],
                 "resultFile": "http://minio.paymenthub.svc.cluster.local:9000/Result_f.csv"}""");
    }

    @Test
    void mergingTwoFilesPutsTheRowsUnderOneHeader() {
        bucket.put("Result_s.csv", "h\ns\n");
        bucket.put("Result_f.csv", "h\nf\n");
        Map<String, Object> job = merge(List.of("s.csv"), List.of("f.csv"), List.of());

        Map<String, Object> after = after(job, completed("mergeSubBatch", job));

        String merged = mergedFile(after);
        assertThat(merged).matches("\\d{13}_b-1\\.csv");
        assertThat(json(after)).isEqualTo(json(after(job, variables("""
                {"mergeFailed": false, "mergeCompleted": true, "mergeIteration": 2, "mergeFiles": ["%s"],
                 "initSuccessSubBatches": ["Result_s.csv"], "initFailureSubBatches": ["Result_f.csv"],
                 "resultFile": "http://minio.paymenthub.svc.cluster.local:9000/%1$s"}""".formatted(merged)))));
        assertThat(bucket.content(merged)).isEqualTo("h\ns\nf\n");
        assertThat(bucket.names()).containsExactly(merged, "Result_f.csv", "Result_s.csv");
    }

    @Test
    void mergingThreeFilesTakesTwoRuns() {
        bucket.put("Result_s.csv", "h\ns\n");
        bucket.put("Result_f.csv", "h\nf\n");
        bucket.put("b.csv", "h\nb\n");
        Map<String, Object> job = merge(List.of("s.csv"), List.of("f.csv"), List.of("b.csv"));

        Map<String, Object> first = after(job, completed("mergeSubBatch", job));
        String merged = mergedFile(first);
        assertThat(json(first)).isEqualTo(json(after(job, variables("""
                {"mergeCompleted": false, "mergeIteration": 2, "mergeFiles": ["%s", "b.csv"],
                 "initSuccessSubBatches": ["Result_s.csv"], "initFailureSubBatches": ["Result_f.csv"]}""".formatted(merged)))));

        Map<String, Object> second = completed("mergeSubBatch", first);
        String last = mergedFile(second);
        assertThat(second).containsAllEntriesOf(Map.of("mergeFailed", false, "mergeCompleted", true, "mergeIteration", 3, "mergeFiles",
                List.of(last), "resultFile", "http://minio.paymenthub.svc.cluster.local:9000/" + last));
        assertThat(bucket.content(last)).isEqualTo("h\ns\nf\nb\n");
    }

    /** Only the names of the first run are those of files. */
    @Test
    void today_everyRunOfTheMergeRenamesTheSubBatchesAgain() {
        Map<String, Object> job = after(merge(List.of("Result_s.csv"), List.of("Result_f.csv"), List.of()),
                Map.of("mergeIteration", 2, "mergeFiles", List.of("m.csv")));

        assertThat(completed("mergeSubBatch", job)).containsEntry("initSuccessSubBatches", List.of("Result_Result_s.csv"))
                .containsEntry("initFailureSubBatches", List.of("Result_Result_f.csv"));
    }

    @Test
    void today_aLaterMergeThatRunsAgainAddsTheRowsAgain() {
        bucket.put("m.csv", "h\ns\n");
        bucket.put("b.csv", "h\nb\n");
        Map<String, Object> job = after(merge(List.of(), List.of(), List.of()),
                Map.of("mergeIteration", 2, "mergeFiles", List.of("m.csv", "b.csv")));

        completed("mergeSubBatch", job);
        completed("mergeSubBatch", job);

        assertThat(bucket.content("m.csv")).isEqualTo("h\ns\nb\nb\n");
    }

    @ParameterizedTest(name = "{0}: {1}")
    @CsvSource({ "ordering, missing", "ordering, unreachable", "ordering, not a number", "ordering, not stored", "splitting, missing",
            "splitting, unreachable", "splitting, not a number", "splitting, no bank", "splitting, not stored", "splitting, half stored",
            "deduplicate, missing", "deduplicate, unreachable", "deduplicate, not a number", "deduplicate, not stored",
            "deduplicate, half stored" })
    void aStepThatCannotDoItsWorkSaysSoOnItsLastTry(String step, String problem) {
        Map<String, Object> completed = completedOnTheLastTry(step, jobWith(problem));

        assertThat(completed).containsEntry(step.replace("deduplicate", "deduplication") + "Failed", true);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            ordering    | missing    | {"orderingFailed": true, "orderedBy": null}
            splitting   | missing    | {"splittingFailed": true, "subBatchCreated": null, "subBatches": null, "subBatchDetails": [], \
                                        "initSuccessSubBatches": [], "initFailureSubBatches": []}
            splitting   | not stored | {"splittingFailed": true, "subBatchCreated": true, "subBatches": [], "subBatchDetails": [], \
                                        "initSuccessSubBatches": [], "initFailureSubBatches": []}
            deduplicate | missing    | {"deduplicationFailed": true, "duplicateTransactionCount": 0}
            """)
    void today_aStepThatFailedAlsoClearsWhatItWouldHaveSet(String step, String problem, String added) {
        Map<String, Object> job = jobWith(problem);

        assertThat(json(after(job, completedOnTheLastTry(step, job)))).isEqualTo(json(after(job, variables(added))));
    }

    @ParameterizedTest
    @ValueSource(strings = { "missing", "unreachable", "not stored" })
    void aFailedMergeEndsTheMerge(String problem) {
        Map<String, Object> job = laterMergeWith(problem);

        assertThat(completedOnTheLastTry("mergeSubBatch", job)).containsEntry("mergeFailed", true).containsEntry("mergeCompleted", true)
                .doesNotContainKey("resultFile");
    }

    @Test
    void today_aFailedMergeCountsItsRunAndRenamesTheSubBatches() {
        assertThat(completedOnTheLastTry("mergeSubBatch", laterMergeWith("missing"))).containsEntry("mergeIteration", 3)
                .containsEntry("initSuccessSubBatches", List.of("Result_s.csv"));
    }

    @Test
    void today_theFirstMergeStopsTheWorkflowWhenTheStorageIsDown() {
        bucket.failNext(99);

        assertThat(zeebe.run("mergeSubBatch", merge(List.of("s.csv"), List.of(), List.of()), 1, 1).retriesLeft()).isZero();
    }

    @StepsSwitched
    static class Switched extends BulkRecording {

        private static final String FILE = HEADER + row(0, "GSMA", "", "") + row(1, "MOJALOOP", "", "");

        @BeforeEach
        void putFile() {
            bucket.put("b.csv", FILE);
        }

        @Test
        void orderingChangesNothing() {
            completes("ordering", JOB, "{}");

            assertThat(bucket.content("b.csv")).isEqualTo(FILE);
        }

        @Test
        void splittingSplitsAnyway() {
            assertThat(completed("splitting", JOB)).containsEntry("splittingFailed", false).containsEntry("subBatchCreated", true);
        }

        /** The rows are given another type, which the step can't write. */
        @Test
        void today_formattingForGsmaAlwaysFails() {
            assertThat(completedOnTheLastTry("formatting", JOB)).containsEntry("formattingFailed", true);

            assertThat(bucket.content("b.csv")).isEqualTo(FILE);
        }

        @Test
        void today_aFailedFormattingAlsoClearsItsStandard() {
            assertThat(completedOnTheLastTry("formatting", JOB)).containsEntry("formattingStandard", null);
        }

        @Test
        void anUnfinishedMergeSaysItHasNotFailed() {
            bucket.put("Result_s.csv", "h\ns\n");
            bucket.put("Result_f.csv", "h\nf\n");

            assertThat(completed("mergeSubBatch", merge(List.of("s.csv"), List.of("f.csv"), List.of("b.csv"))))
                    .containsEntry("mergeFailed", false).containsEntry("mergeCompleted", false);
        }
    }

    private Map<String, Object> jobWith(String problem) {
        switch (problem) {
            case "not a number" -> bucket.put("b.csv", HEADER + row(0, "GSMA", "", "").replace(",7,", ",seven,"));
            case "no bank" -> bucket.put("b.csv", HEADER + row(0, "GSMA", "", "a") + row(1, "GSMA", "", ""));
            // the same payment twice, by two banks: a duplicate, and two sub-batches
            case "not stored", "half stored" -> bucket.put("b.csv", HEADER + row(0, "GSMA", "", "a") + row(0, "GSMA", "", "b"));
            default -> {
            }
        }
        breakStorage(problem);
        return after(JOB, Map.of("deduplicationEnabled", true, "batchAccountLookup", true));
    }

    private Map<String, Object> laterMergeWith(String problem) {
        bucket.put("m.csv", "h\ns\n");
        if (!"missing".equals(problem)) {
            bucket.put("b.csv", "h\nb\n");
        }
        breakStorage(problem);
        return after(merge(List.of("s.csv"), List.of(), List.of()), Map.of("mergeIteration", 2, "mergeFiles", List.of("m.csv", "b.csv")));
    }

    private static Map<String, Object> merge(List<String> paid, List<String> failed, List<String> subBatches) {
        return after(JOB, Map.of("initSuccessSubBatches", paid, "initFailureSubBatches", failed, "subBatches", subBatches));
    }

    private static String mergedFile(Map<String, Object> completed) {
        return (String) ((List<?>) completed.get("mergeFiles")).get(0);
    }

    @SuppressWarnings("unchecked")
    private static List<String> subBatches(Map<String, Object> completed) {
        return (List<String>) completed.get("subBatches");
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> details(Map<String, Object> completed) {
        return (List<Map<String, Object>>) completed.get("subBatchDetails");
    }

    private List<String> rows(String name) {
        return bucket.content(name).lines().skip(1).toList();
    }

    private String contents(List<String> names) {
        return names.stream().map(name -> name + "\n" + bucket.content(name)).reduce("", String::concat);
    }
}
