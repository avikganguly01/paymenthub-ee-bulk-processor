package org.mifos.processor.bulk.utility;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.Transaction;

/** PHEE-493: the batch's payer and currency, which its payer's bank authorizes against. */
class BatchPayerTest {

    private static Transaction row(String payerType, String payer, String currency) {
        Transaction row = new Transaction();
        row.setPayerIdentifierType(payerType);
        row.setPayerIdentifier(payer);
        row.setCurrency(currency);
        return row;
    }

    @Test
    void rowsWithOnePayerGiveTheBatchItsPayerAndCurrency() {
        BatchPayer payer = BatchPayer.of(List.of(row("MSISDN", "0413356886", "usd"), row("MSISDN", " 0413356886", "USD")));
        assertThat(payer).isEqualTo(new BatchPayer("MSISDN", "0413356886", "USD"));
    }

    @Test
    void rowsWithMoreThanOnePayerGiveNone_butKeepTheCurrency() {
        BatchPayer payer = BatchPayer.of(List.of(row("MSISDN", "0413356886", "USD"), row("MSISDN", "0413356887", "USD")));
        assertThat(payer).isEqualTo(new BatchPayer(null, null, "USD"));
        // the same number as another type is another payer
        assertThat(BatchPayer.of(List.of(row("MSISDN", "1", "USD"), row("ACCOUNT_ID", "1", "USD"))).identifier()).isNull();
    }

    @Test
    void aRowWithNoPayerDoesntMakeThePayerAmbiguous_andNoRowsGiveNothing() {
        assertThat(BatchPayer.of(List.of(row("MSISDN", "0413356886", "USD"), row(null, " ", "USD"))).identifier()).isEqualTo("0413356886");
        assertThat(BatchPayer.of(null)).isEqualTo(new BatchPayer(null, null, null));
    }
}
