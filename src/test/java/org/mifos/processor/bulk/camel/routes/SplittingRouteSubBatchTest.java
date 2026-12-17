package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.SequenceWriter;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import java.io.File;
import java.io.FileReader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mifos.processor.bulk.schema.Transaction;

/**
 * PHEE-507: sub-batches were built from the file's raw lines, split on commas by position. After a step had rewritten
 * the file (ordering, on by default), values were quoted and columns reordered, so request_ids kept their quotes and
 * other fields came from the wrong columns. Sub-batches now come from the rows parsed by header.
 */
class SplittingRouteSubBatchTest {

    @TempDir
    Path dir;

    private static Transaction row(int id) {
        Transaction row = new Transaction();
        row.setId(id);
        row.setRequestId("44fef1b2-5251-4d10-9f47-a30986" + String.format("%06d", id));
        row.setPaymentMode("MOJALOOP");
        row.setAmount("10");
        row.setCurrency("USD");
        row.setNote("Payment to Amelia, with a comma");
        row.setProgramShortCode("SP001");
        row.setCycle("2026-11");
        row.setPayeeDfspId("bluebank");
        return row;
    }

    @Test
    void aRewrittenFileSplitsIntoSubBatchesWithEveryFieldIntact() throws Exception {
        CsvMapper csvMapper = new CsvMapper();
        File file = dir.resolve("batch.csv").toFile();
        // as direct:update-file writes it (ordering rewrites the file this way)
        try (SequenceWriter writer = csvMapper.writerWithSchemaFor(Transaction.class)
                .with(csvMapper.schemaFor(Transaction.class).withHeader()).writeValues(file)) {
            writer.writeAll(List.of(row(1), row(2), row(3)));
        }
        // as direct:get-transaction-array reads it
        List<Transaction> parsed;
        try (FileReader reader = new FileReader(file)) {
            MappingIterator<Transaction> rows = csvMapper.readerWithSchemaFor(Transaction.class).with(CsvSchema.emptySchema().withHeader())
                    .readValues(reader);
            parsed = new ArrayList<>(rows.readAll());
        }

        List<List<Transaction>> subBatches = SplittingRoute.subBatches(parsed, 2);

        assertThat(subBatches).hasSize(2);
        assertThat(subBatches.get(0)).hasSize(2);
        assertThat(subBatches.get(1)).hasSize(1);
        assertThat(subBatches.get(0).get(0).getBatchId()).isEqualTo(subBatches.get(0).get(1).getBatchId())
                .isNotEqualTo(subBatches.get(1).get(0).getBatchId());
        Transaction first = subBatches.get(0).get(0);
        assertThat(first.getRequestId()).isEqualTo(row(1).getRequestId());
        assertThat(first.getNote()).isEqualTo("Payment to Amelia, with a comma");
        assertThat(first.getProgramShortCode()).isEqualTo("SP001");
        assertThat(first.getCycle()).isEqualTo("2026-11");
        assertThat(first.getPayeeDfspId()).isEqualTo("bluebank");
    }

    @Test
    void aSubBatchSizeBelowOneIsRejected() {
        assertThatThrownBy(() -> SplittingRoute.subBatches(List.of(row(1)), 0)).hasMessageContaining("sub-batch-size");
        assertThatThrownBy(() -> SplittingRoute.subBatches(List.of(row(1)), -2)).hasMessageContaining("sub-batch-size");
    }
}
