package org.mifos.processor.bulk.steps;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.mifos.processor.bulk.recording.BulkRecording;

/** The file steps when the storage fails and when Zeebe runs them again. */
class StepsRunTwiceTest extends BulkRecording {

    private static final Map<String, Object> JOB = Map.of("filename", "b.csv", "batchId", "b-1", "deduplicationEnabled", true,
            "initSuccessSubBatches", List.of(), "initFailureSubBatches", List.of(), "subBatches", List.of("b.csv", "c.csv"));

    /** The first and the last row pay the same amount to the same payee. */
    private static final String FILE = HEADER + row(0, "GSMA", "", "") + row(1, "MOJALOOP", "", "") + row(0, "GSMA", "", "");

    @ParameterizedTest
    @CsvSource({ "ordering, orderingFailed", "splitting, splittingFailed", "deduplicate, deduplicationFailed",
            "mergeSubBatch, mergeFailed" })
    void aStorageErrorIsTriedAgain(String step, String failed) {
        bucket.put("b.csv", FILE);
        bucket.put("c.csv", FILE);
        bucket.failNext(1);

        Outcome first = zeebe.run(step, JOB);

        assertThat(first.retriesLeft()).isEqualTo(2);
        assertThat(first.backoff()).isEqualTo(Duration.ofSeconds(10));
        assertThat(completed(step, JOB)).containsEntry(failed, false);
    }

    @ParameterizedTest
    @CsvSource({ "ordering, orderingFailed", "splitting, splittingFailed", "deduplicate, deduplicationFailed" })
    void theLastTryUsesTheOldVariable(String step, String failed) {
        bucket.failNext(99);

        assertThat(completedOnTheLastTry(step, JOB)).containsEntry(failed, true).containsOnlyKeys(failed, "errorInformation");
    }

    @Test
    void deduplicateHasOneTry() {
        bucket.failNext(99);

        assertThat(completed(zeebe.run("deduplicate", JOB, 0, 1))).containsEntry("deduplicationFailed", true)
                .containsOnlyKeys("deduplicationFailed", "errorInformation");
    }

    @Test
    void aFailedMergeEndsTheLoop() {
        bucket.failNext(99);

        assertThat(completedOnTheLastTry("mergeSubBatch", JOB)).containsEntry("mergeFailed", true).containsEntry("mergeCompleted", true)
                .containsOnlyKeys("mergeFailed", "mergeCompleted", "errorInformation");
    }

    @ParameterizedTest(name = "{0} uploads work in the first run")
    @ValueSource(ints = { 1, 99 })
    void aSecondRunStillReportsTheDuplicates(int uploads) {
        bucket.put("b.csv", FILE);
        bucket.failUploadsAfter(uploads);
        zeebe.run("deduplicate", JOB);
        bucket.failUploadsAfter(Integer.MAX_VALUE);

        assertThat(completed("deduplicate", JOB)).containsEntry("duplicateTransactionCount", 1).containsEntry("failedTransactionFile",
                "duplicate_transaction_b.csv");

        assertThat(bucket.content("duplicate_transaction_b.csv").lines()).hasSize(2);
        assertThat(bucket.content("b.csv").lines()).hasSize(3);
    }

    @Test
    void aMissingAndAnEmptyValueAreTheSameInEveryRun() {
        String empty = "0,r-0,GSMA,MSISDN,27710101999,MSISDN,27710102990,7,,x,,,,,\n";
        String missing = "1,r-1,GSMA,MSISDN,27710101999,MSISDN,27710102990,7\n";
        bucket.put("b.csv", HEADER + empty + missing + row(2, "GSMA", "", "") + row(2, "GSMA", "", ""));
        assertThat(completed("deduplicate", JOB)).containsEntry("duplicateTransactionCount", 2);
        String kept = bucket.content("b.csv");
        String duplicates = bucket.content("duplicate_transaction_b.csv");

        assertThat(completed("deduplicate", JOB)).containsEntry("duplicateTransactionCount", 2);

        assertThat(bucket.content("b.csv")).isEqualTo(kept);
        assertThat(bucket.content("duplicate_transaction_b.csv")).isEqualTo(duplicates);
    }

    @ParameterizedTest
    @ValueSource(strings = { "ordering", "formatting" })
    void aSecondRunGivesTheSameFile(String step) {
        bucket.put("b.csv", FILE);
        completed(step, JOB);
        String first = bucket.content("b.csv");

        completed(step, JOB);

        assertThat(bucket.content("b.csv")).isEqualTo(first);
    }

    @Test
    void aSecondSplitFitsTogether() {
        bucket.put("b.csv", FILE);
        Map<String, Object> first = completed("splitting", JOB);
        Set<String> names = bucket.names();

        Map<String, Object> second = completed("splitting", JOB);

        assertThat(subBatches(second)).hasSize(2).allSatisfy(subBatch -> {
            List<String> rows = bucket.content((String) subBatch.get("requestFile")).lines().skip(1).toList();
            assertThat(rows).allMatch(row -> row.contains((String) subBatch.get("subBatchId")));
            assertThat(bucket.content("b.csv").lines().toList()).containsAll(rows);
        });
        subBatches(first).forEach(subBatch -> subBatch.remove("startedAt"));
        subBatches(second).forEach(subBatch -> subBatch.remove("startedAt"));
        assertThat(second).isEqualTo(first);
        assertThat(bucket.names()).isEqualTo(names);
    }

    @Test
    void twoBatchesShareNoSubBatch() {
        bucket.put("b.csv", FILE);
        bucket.put("c.csv", FILE);
        Map<String, Object> other = new HashMap<>(JOB);
        other.put("filename", "c.csv");

        List<Map<String, Object>> all = new ArrayList<>(subBatches(completed("splitting", JOB)));
        all.addAll(subBatches(completed("splitting", other)));

        assertThat(all).hasSize(4);
        assertThat(all).extracting("subBatchId").doesNotHaveDuplicates();
        assertThat(all).extracting("requestFile").doesNotHaveDuplicates();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> subBatches(Map<String, Object> completed) {
        return (List<Map<String, Object>>) completed.get("subBatchDetails");
    }

    @Test
    void aSplitThatStopsLeavesTheBatchFile() {
        bucket.put("b.csv", FILE);
        bucket.failUploadsAfter(2);

        assertThat(zeebe.run("splitting", JOB).retriesLeft()).isEqualTo(2);

        assertThat(bucket.content("b.csv")).isEqualTo(FILE);
    }

    @Test
    void aSecondMergeHasEachRowOnce() {
        bucket.put("m.csv", "h\ns\n");
        bucket.put("b.csv", "h\nb\n");
        Map<String, Object> job = after(JOB, Map.of("mergeIteration", 2, "mergeFiles", List.of("m.csv", "b.csv")));

        Map<String, Object> first = completed("mergeSubBatch", job);
        Map<String, Object> second = completed("mergeSubBatch", job);

        assertThat(List.of(first, second))
                .allSatisfy(run -> assertThat(bucket.content((String) ((List<?>) run.get("mergeFiles")).get(0))).isEqualTo("h\ns\nb\n"));
        assertThat(bucket.content("m.csv")).isEqualTo("h\ns\n");
    }

    @StepsSwitched
    static class Switched extends BulkRecording {

        @Test
        void theLastTryOfFormattingUsesTheOldVariable() {
            assertThat(completedOnTheLastTry("formatting", JOB)).containsEntry("formattingFailed", true)
                    .containsOnlyKeys("formattingFailed", "errorInformation");
        }
    }
}
