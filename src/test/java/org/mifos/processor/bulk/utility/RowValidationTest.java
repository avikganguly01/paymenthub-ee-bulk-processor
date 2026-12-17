package org.mifos.processor.bulk.utility;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;

/** Every row of a batch file is checked at intake; a bad row is left out and reported, the rest go on (PHEE-490). */
class RowValidationTest {

    private static final Predicate<String> KNOWN = Set.of("MOJALOOP", "CLOSEDLOOP", "GSMA")::contains;
    private static final Map<String, List<String>> TYPES = Map.of("closedloop", List.of("msisdn", "ACCOUNT_ID"));

    // a named no-op: spotless writes an empty lambda as {}, which checkstyle's WhitespaceAround refuses
    private static void asIs(Transaction transaction) {}

    private static Transaction row(int id, Consumer<Transaction> change) {
        Transaction t = new Transaction();
        t.setId(id);
        t.setRequestId("req-" + id);
        t.setPaymentMode("CLOSEDLOOP");
        t.setPayeeIdentifierType("MSISDN");
        t.setPayeeIdentifier("0423810477");
        t.setAmount("10.50");
        t.setCurrency("USD");
        change.accept(t);
        return t;
    }

    private static RejectedPayee only(Transaction bad) {
        RowValidation.Outcome outcome = RowValidation.check(List.of(row(0, RowValidationTest::asIs), bad),
                mode -> KNOWN.test(mode.toUpperCase()), TYPES);
        assertThat(outcome.kept()).extracting(Transaction::getRequestId).containsExactly("req-0");
        assertThat(outcome.rejected()).hasSize(1);
        RejectedPayee r = outcome.rejected().get(0);
        assertThat(r.status()).isEqualTo("RJCT");
        assertThat(r.failureReason()).hasSizeLessThanOrEqualTo(100);
        return r;
    }

    @Test
    void goodRowsAllPass() {
        RowValidation.Outcome outcome = RowValidation.check(List.of(row(0, RowValidationTest::asIs), row(1, t -> t.setAmount("3")),
                row(2, t -> t.setPaymentMode("mojaloop")), row(3, t -> t.setPayeeIdentifierType("account_id"))),
                mode -> KNOWN.test(mode.toUpperCase()), TYPES);
        assertThat(outcome.rejected()).isEmpty();
        assertThat(outcome.kept()).hasSize(4);
    }

    @Test
    void missingFieldsAreNamed() {
        RejectedPayee r = only(row(1, t -> {
            t.setAmount(" ");
            t.setPayeeIdentifier(null);
        }));
        assertThat(r.reasonCode()).isEqualTo(RowValidation.MISSING_FIELD);
        assertThat(r.failureReason()).isEqualTo("Missing payee_identifier, amount");
        assertThat(r.instructionID()).isEqualTo("req-1");
    }

    @Test
    void aRowWithoutARequestIdIsNamedByItsRow() {
        RejectedPayee r = only(row(7, t -> t.setRequestId("")));
        assertThat(r.instructionID()).isEqualTo("row-7");
        assertThat(r.reasonCode()).isEqualTo(RowValidation.MISSING_FIELD);
    }

    @Test
    void theCurrencyMustBeAnIso4217Code() {
        assertThat(only(row(1, t -> t.setCurrency("XYZ"))).reasonCode()).isEqualTo(RowValidation.BAD_CURRENCY);
        assertThat(only(row(1, t -> t.setCurrency("US"))).reasonCode()).isEqualTo(RowValidation.BAD_CURRENCY);
        // case is ignored, as the file's currency check ignores it
        assertThat(RowValidation.check(List.of(row(1, t -> t.setCurrency("usd"))), KNOWN, TYPES).rejected()).isEmpty();
    }

    @Test
    void theAmountMustBeAPositiveDecimal() {
        assertThat(only(row(1, t -> t.setAmount("ten"))).reasonCode()).isEqualTo(RowValidation.BAD_AMOUNT);
        assertThat(only(row(1, t -> t.setAmount("0"))).failureReason()).isEqualTo("Amount must be greater than zero");
        assertThat(only(row(1, t -> t.setAmount("-5"))).reasonCode()).isEqualTo(RowValidation.BAD_AMOUNT);
        // BigDecimal would take these; later steps may not
        assertThat(only(row(1, t -> t.setAmount("1E+3"))).reasonCode()).isEqualTo(RowValidation.BAD_AMOUNT);
        assertThat(only(row(1, t -> t.setAmount("+10"))).reasonCode()).isEqualTo(RowValidation.BAD_AMOUNT);
    }

    @Test
    void theAmountMustFitTheCurrencysDecimalPlaces() {
        assertThat(only(row(1, t -> t.setAmount("10.555"))).failureReason()).isEqualTo("Amount has more than 2 decimal places for USD");
        assertThat(only(row(1, t -> {
            t.setCurrency("JPY");
            t.setAmount("100.5");
        })).reasonCode()).isEqualTo(RowValidation.BAD_AMOUNT);
        // trailing zeros are not extra places
        assertThat(RowValidation.check(List.of(row(1, t -> t.setAmount("10.500"))), KNOWN, TYPES).rejected()).isEmpty();
    }

    @Test
    void thePaymentModeMustBeKnown() {
        assertThat(only(row(1, t -> t.setPaymentMode("CARRIER_PIGEON"))).reasonCode()).isEqualTo(RowValidation.UNKNOWN_MODE);
    }

    @Test
    void thePayeeIdentifierTypeMustSuitTheMode() {
        assertThat(only(row(1, t -> t.setPayeeIdentifierType("EMAIL"))).reasonCode()).isEqualTo(RowValidation.BAD_IDENTIFIER_TYPE);
        // a mode with no list accepts any type
        assertThat(RowValidation.check(List.of(row(1, t -> {
            t.setPaymentMode("GSMA");
            t.setPayeeIdentifierType("EMAIL");
        })), KNOWN, TYPES).rejected()).isEmpty();
    }

    @Test
    void aLongValueIsCutToTheSpecsHundredCharacters() {
        assertThat(only(row(1, t -> t.setPaymentMode("M".repeat(300)))).failureReason()).hasSize(100).endsWith("...");
    }
}
