package org.mifos.processor.bulk.utility;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * PHEE-529: a batch file holds one valid currency; a row that doesn't parse is refused, not accepted silently.
 */
class BatchCurrenciesTest {

    private static final String HEADER = "id,request_id,payment_mode,payee_identifier_type,payee_identifier,amount,currency,note\n";

    @TempDir
    Path dir;

    @Test
    void oneCurrencyIsAccepted_ignoringCaseAndSpaces() throws IOException {
        assertThat(BatchCurrencies
                .check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10.50,USD,x\n1,r1,closedloop,MSISDN,0495822413,16.25,usd ,y\n")))
                .isNull();
    }

    @Test
    void twoCurrenciesAreRejectedWithBothNamed() throws IOException {
        BatchCurrencies.Rejection rejection = BatchCurrencies
                .check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,x\n1,r1,closedloop,MSISDN,0495822413,1000,KES,y\n"));

        assertThat(rejection.error()).isEqualTo("Mixed currencies");
        assertThat(rejection.description()).isEqualTo(
                "The file has amounts in more than one currency (KES, USD). A batch must be in one currency: send one file per currency.");
    }

    @Test
    void aQuotedCommaDoesNotShiftTheCurrencyColumn() throws IOException {
        assertThat(BatchCurrencies.check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,\"rent, May\"\n"))).isNull();
    }

    @Test
    void anUnquotedCommaIsRefusedWithItsLine() throws IOException {
        BatchCurrencies.Rejection rejection = BatchCurrencies
                .check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,x\n1,r1,closedloop,MSISDN,0495822413,5,USD,rent, May\n"));

        assertThat(rejection.error()).isEqualTo("Invalid file structure");
        assertThat(rejection.description()).isEqualTo("Line 3 has 9 values; the header has 8.");
    }

    @Test
    void anUnterminatedQuoteIsRefused() throws IOException {
        BatchCurrencies.Rejection rejection = BatchCurrencies
                .check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,\"never closed\n"));

        assertThat(rejection.error()).isEqualTo("Invalid file structure");
        assertThat(rejection.description()).startsWith("Line 2 can't be read:");
    }

    /**
     * A row with a missing or invalid currency is the row checks' to leave out, not a reason to refuse the file
     * (PHEE-490).
     */
    @Test
    void aRowWithoutACurrencyDoesntRefuseTheFile() throws IOException {
        assertThat(
                BatchCurrencies.check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,x\n1,r1,closedloop,MSISDN,0495822413,5,,y\n")))
                .isNull();
    }

    @Test
    void aCodeThatIsntIsoDoesntRefuseTheFileOrCountAsASecondCurrency() throws IOException {
        assertThat(BatchCurrencies
                .check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,x\n1,r1,closedloop,MSISDN,0495822413,5,USDT,y\n"))).isNull();
        assertThat(BatchCurrencies.check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,XYZ,x\n"))).isNull();
    }

    /** With the row checks off, nothing else would leave such a row out: it refuses the file, as before (PHEE-529). */
    @Test
    void withoutRowChecksAMissingOrInvalidCurrencyStillRefusesTheFile() throws IOException {
        assertThat(BatchCurrencies
                .check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,x\n1,r1,closedloop,MSISDN,0495822413,5,,y\n"), false)
                .description()).isEqualTo("Line 3 has no currency.");
        assertThat(BatchCurrencies.check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USDT,x\n"), false).description())
                .isEqualTo("Line 2: USDT isn't an ISO 4217 currency code.");
    }

    @Test
    void aFileWithoutACurrencyColumnOrRowsIsRefused() throws IOException {
        assertThat(BatchCurrencies.check(csv("id,request_id,amount\n0,r0,10\n")).description())
                .isEqualTo("The file has no currency column.");
        assertThat(BatchCurrencies.check(csv("")).description()).isEqualTo("The file is empty.");
    }

    @Test
    void blankLinesAreSkipped() throws IOException {
        assertThat(BatchCurrencies.check(csv(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,x\n\n"))).isNull();
    }

    private File csv(String content) throws IOException {
        Path path = dir.resolve("batch.csv");
        Files.writeString(path, content);
        return path.toFile();
    }
}
