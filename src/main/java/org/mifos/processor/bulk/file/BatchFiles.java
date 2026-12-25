package org.mifos.processor.bulk.file;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.properties.ApplicationProperties;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.schema.TransactionResult;
import org.mifos.processor.bulk.utility.CsvWriter;
import org.mifos.processor.bulk.utility.Utils;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.util.FileSystemUtils;

/** The batch files in the bucket, as rows. Local copies live in a temporary folder and are deleted. */
@Component
public class BatchFiles {

    private final FileTransferService storage;
    private final CsvMapper csvMapper;
    private final String bucket;

    public BatchFiles(@Qualifier("awsStorage") FileTransferService storage, CsvMapper csvMapper, ApplicationProperties application) {
        this.storage = storage;
        this.csvMapper = csvMapper;
        this.bucket = application.bucketName();
    }

    public List<Transaction> rows(String name) {
        byte[] content = content(name);
        try (Reader reader = new InputStreamReader(new ByteArrayInputStream(content), UTF_8)) {
            return parse(csvMapper, reader);
        } catch (IOException | RuntimeException e) {
            throw unreadable(name, e);
        }
    }

    /** The rows of a batch file whose first line names the columns. */
    public static List<Transaction> parse(CsvMapper csvMapper, Reader reader) throws IOException {
        try (MappingIterator<Transaction> rows = csvMapper.readerWithSchemaFor(Transaction.class).with(CsvSchema.emptySchema().withHeader())
                .readValues(reader)) {
            return rows.readAll();
        }
    }

    /** With a header line. */
    public void saveRows(String name, List<Transaction> rows) {
        store(name, file -> CsvWriter.writeToCsv(rows, Transaction.class, csvMapper, true, file.toString()));
    }

    public void saveResults(String name, List<TransactionResult> results) {
        store(name, file -> CsvWriter.writeToCsv(results, TransactionResult.class, csvMapper, true, file.toString()));
    }

    /** One header, first's rows, then second's. */
    public void merge(String first, String second, String target) {
        store(target, file -> {
            Files.write(file, content(first));
            Path rest = Files.write(Files.createTempFile(file.getParent(), "second", null), content(second));
            Utils.mergeCsvFile(file.toString(), rest.toString());
        });
    }

    public boolean exists(String name) {
        return storage.fileExists(name, bucket);
    }

    private byte[] content(String name) {
        try {
            // the Azure storage answers null when it fails
            return Objects.requireNonNull(storage.downloadFile(name, bucket));
        } catch (RuntimeException e) {
            throw unreadable(name, e);
        }
    }

    /** Without the exception as the cause: a parser's message quotes the file. */
    private static TryAgainException unreadable(String name, Exception e) {
        return new TryAgainException("Could not read " + name + " (" + e.getClass().getSimpleName() + ")");
    }

    private interface Content {

        void writeTo(Path file) throws IOException;
    }

    private void store(String name, Content content) {
        try {
            Path folder = Files.createTempDirectory("batch");
            try {
                Path file = folder.resolve(name);
                content.writeTo(file);
                storage.uploadFile(file.toFile(), bucket);
            } finally {
                FileSystemUtils.deleteRecursively(folder);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Could not store " + name, e);
        }
    }
}
