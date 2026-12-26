package org.mifos.processor.bulk.file;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import java.io.File;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.properties.ApplicationProperties;
import org.mifos.processor.bulk.recording.BucketInMemory;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.schema.TransactionResult;

class BatchFilesTest {

    private static final String HEADER = "id,request_id,payment_mode,payee_identifier,amount,note";

    private final List<File> localCopies = new ArrayList<>();
    private final BucketInMemory bucket = new BucketInMemory() {

        @Override
        public String uploadFile(File file, String bucketName) {
            localCopies.add(file);
            return super.uploadFile(file, bucketName);
        }
    };
    private final BatchFiles files = new BatchFiles(bucket, new CsvMapper(), new ApplicationProperties("paymenthub-ee"));

    private static Transaction row(String amount) {
        Transaction row = new Transaction();
        row.setRequestId("007");
        row.setPayeeIdentifier("+27710101999");
        row.setAmount(amount);
        row.setNote("rent, \"May\"\nfor Zoë 🏠 ");
        row.setPayeeDfspId("");
        return row;
    }

    @Test
    void aMissingFileIsNamed() {
        assertThatThrownBy(() -> files.rows("gone.csv")).isInstanceOf(TryAgainException.class)
                .hasMessageStartingWith("Could not read gone.csv");
    }

    /** The Azure client answers null when a download fails. */
    @Test
    void aFailedDownloadNamesTheFile() {
        BatchFiles nothing = new BatchFiles(mock(FileTransferService.class), new CsvMapper(), new ApplicationProperties("paymenthub-ee"));

        assertThatThrownBy(() -> nothing.rows("batch-42.csv")).isInstanceOf(TryAgainException.class).hasMessageContaining("batch-42.csv");
    }

    @Test
    void anAmountThatIsNotANumberIsNotQuoted() {
        bucket.put("b.csv", HEADER + "\n1,r1,x,0710,seven,z\n");

        assertThatThrownBy(() -> files.rows("b.csv")).isInstanceOf(TryAgainException.class)
                .hasMessage("Could not read b.csv (IllegalArgumentException)").hasNoCause();
    }

    @Test
    void aMergeWithAMissingFileNamesIt() {
        bucket.put("a.csv", HEADER);

        assertThatThrownBy(() -> files.merge("a.csv", "gone.csv", "ab.csv")).isInstanceOf(TryAgainException.class)
                .hasMessageStartingWith("Could not read gone.csv");
    }

    @ParameterizedTest
    @ValueSource(strings = { "\n", "\r\n", "\r" })
    void mergeKeepsTheRowsWhateverEndsTheLines(String end) {
        bucket.put("a.csv", HEADER + end + "1,r1,x,0710,7,z" + end);
        bucket.put("b.csv", HEADER + end + "2,r2,x,0711,8,y" + end);

        files.merge("a.csv", "b.csv", "ab.csv");

        assertThat(bucket.content("ab.csv").lines()).containsExactly(HEADER, "1,r1,x,0710,7,z", "2,r2,x,0711,8,y");
    }

    @Test
    void rowsSurviveARoundTrip() {
        List<Transaction> rows = List.of(row("100.10"), row("1000000.00"));

        files.saveRows("b.csv", rows);

        assertThat(files.rows("b.csv"))
                .usingRecursiveFieldByFieldElementComparatorOnFields("requestId", "payeeIdentifier", "amount", "note", "payeeDfspId")
                .isEqualTo(rows);
    }

    @Test
    void resultsAreSavedWithTheirStatus() {
        TransactionResult result = new TransactionResult();
        result.setStatus("Failed");

        files.saveResults("Result_b.csv", List.of(result));

        assertThat(bucket.content("Result_b.csv")).startsWith("id,request_id,").contains("status,error_code").contains("Failed");
    }

    @Test
    void nothingIsLeftOnDisk() {
        files.saveRows("b.csv", List.of(row("1")));
        bucket.failUploadsAfter(0);
        assertThatThrownBy(() -> files.saveRows("c.csv", List.of(row("1")))).isInstanceOf(TryAgainException.class)
                .hasMessage("Could not store c.csv (SdkClientException)");

        assertThat(localCopies).hasSize(2).allSatisfy(file -> assertThat(file.getParentFile()).doesNotExist());
    }

    @Test
    void mergeKeepsOneHeader() {
        bucket.put("a.csv", HEADER + "\n1,r1,x,0710,7,Zoë");
        bucket.put("b.csv", HEADER + "\n2,r2,x,0711,8,y\n");

        files.merge("a.csv", "b.csv", "ab.csv");

        assertThat(bucket.content("ab.csv")).isEqualTo(HEADER + "\n1,r1,x,0710,7,Zoë\n2,r2,x,0711,8,y\n");
        assertThat(files.exists("ab.csv")).isTrue();
        assertThat(files.exists("abc.csv")).isFalse();
    }

    @Test
    void anEmptyFirstFileLeavesTheSecondsHeader() {
        bucket.put("a.csv", "");
        bucket.put("b.csv", HEADER + "\n2,r2,x,0711,8,y\n");

        files.merge("a.csv", "b.csv", "ab.csv");

        assertThat(bucket.content("ab.csv")).isEqualTo(bucket.content("b.csv"));
    }

    @Test
    void aSecondFileWithoutRowsAddsNothing() {
        bucket.put("a.csv", HEADER + "\n1,r1,x,0710,7,z\n");
        bucket.put("b.csv", HEADER);

        files.merge("a.csv", "b.csv", "ab.csv");

        assertThat(bucket.content("ab.csv")).isEqualTo(bucket.content("a.csv"));
    }
}
