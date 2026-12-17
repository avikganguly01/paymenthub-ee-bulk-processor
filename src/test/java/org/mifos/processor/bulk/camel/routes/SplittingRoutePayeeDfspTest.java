package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import java.io.File;
import java.io.FileReader;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mifos.processor.bulk.schema.Transaction;

/**
 * PHEE-507: a payee registered without a banking institution code has no payee DFSP. Splitting reads the rows back from
 * the CSV, where that is "", not null, so the check has to catch both.
 */
class SplittingRoutePayeeDfspTest {

    @TempDir
    Path dir;

    @Test
    void aRowWithoutADfspIsCaughtAfterACsvRoundTrip() throws Exception {
        Transaction withDfsp = new Transaction();
        withDfsp.setId(1);
        withDfsp.setAmount("10");
        withDfsp.setPayeeDfspId("bluebank");
        Transaction withoutDfsp = new Transaction();
        withoutDfsp.setId(2);
        withoutDfsp.setAmount("10");
        withoutDfsp.setPayeeDfspId(null);
        CsvMapper csvMapper = new CsvMapper();
        File file = dir.resolve("batch.csv").toFile();
        // as direct:update-file writes it, and direct:get-transaction-array reads it
        try (var writer = csvMapper.writerWithSchemaFor(Transaction.class).with(csvMapper.schemaFor(Transaction.class).withHeader())
                .writeValues(file)) {
            writer.writeAll(List.of(withDfsp, withoutDfsp));
        }
        List<Transaction> readBack;
        try (FileReader reader = new FileReader(file)) {
            MappingIterator<Transaction> rows = csvMapper.readerWithSchemaFor(Transaction.class).with(CsvSchema.emptySchema().withHeader())
                    .readValues(reader);
            readBack = rows.readAll();
        }

        assertThat(readBack.get(1).getPayeeDfspId()).isNotNull();
        assertThat(SplittingRoute.rowsWithoutPayeeDfsp(readBack)).isEqualTo(1);
    }
}
