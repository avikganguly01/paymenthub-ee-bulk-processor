package org.mifos.processor.bulk.utility;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Currency;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;

/**
 * The checks every row of a batch file passes at intake (PHEE-490). A row that fails is left out of the batch and
 * reported like a payee the account lookup rejects: status {@code RJCT} with an ISO 20022 external status reason code
 * (the GovStack spec names none, so the choice is PH-EE's, kept here in one place):
 * <ul>
 * <li>{@code CH21}: a required field is missing (request_id, payment_mode, payee_identifier_type, payee_identifier,
 * amount, currency);</li>
 * <li>{@code AM11}: the currency is not an ISO 4217 code;</li>
 * <li>{@code AM12}: the amount is not a positive decimal, or has more decimal places than the currency allows;</li>
 * <li>{@code AG03}: the payment mode is not one this Payment Hub knows;</li>
 * <li>{@code AC14}: the payee identifier type is not one the payment mode accepts.</li>
 * </ul>
 */
public final class RowValidation {

    public static final String MISSING_FIELD = "CH21";
    public static final String BAD_CURRENCY = "AM11";
    public static final String BAD_AMOUNT = "AM12";
    public static final String UNKNOWN_MODE = "AG03";
    public static final String BAD_IDENTIFIER_TYPE = "AC14";

    /** The rows that passed, in file order, and a rejection for each row that didn't. */
    public record Outcome(List<Transaction> kept, List<RejectedPayee> rejected) {
    }

    private RowValidation() {}

    /**
     * Checks each row.
     *
     * @param knownMode
     *            whether a payment mode is one this Payment Hub knows (case-insensitive)
     * @param payeeIdentifierTypes
     *            the identifier types each mode accepts; a mode not listed accepts any
     */
    public static Outcome check(List<Transaction> rows, Predicate<String> knownMode, Map<String, List<String>> payeeIdentifierTypes) {
        Map<String, Set<String>> types = payeeIdentifierTypes.entrySet().stream()
                .collect(Collectors.toMap(e -> e.getKey().toUpperCase(Locale.ROOT),
                        e -> e.getValue().stream().map(t -> t.trim().toUpperCase(Locale.ROOT)).collect(Collectors.toSet()), (a, b) -> a));
        List<Transaction> kept = new ArrayList<>();
        List<RejectedPayee> rejected = new ArrayList<>();
        for (Transaction row : rows) {
            String[] problem = problem(row, knownMode, types);
            if (problem == null) {
                kept.add(row);
            } else {
                rejected.add(new RejectedPayee(instructionId(row), row.getPayeeIdentifier(), "RJCT", problem[0], problem[1],
                        row.getAmount(), row.getCurrency()));
            }
        }
        return new Outcome(kept, rejected);
    }

    /** The row's request ID; a row without one is named by its id column, so each rejection stays its own. */
    static String instructionId(Transaction row) {
        return blank(row.getRequestId()) ? "row-" + row.getId() : row.getRequestId().trim();
    }

    /** {code, reason} for the first check the row fails, or null. Reasons stay within the spec's 100 characters. */
    static String[] problem(Transaction row, Predicate<String> knownMode, Map<String, Set<String>> types) {
        List<String> missing = new ArrayList<>();
        if (blank(row.getRequestId())) {
            missing.add("request_id");
        }
        if (blank(row.getPaymentMode())) {
            missing.add("payment_mode");
        }
        if (blank(row.getPayeeIdentifierType())) {
            missing.add("payee_identifier_type");
        }
        if (blank(row.getPayeeIdentifier())) {
            missing.add("payee_identifier");
        }
        if (blank(row.getAmount())) {
            missing.add("amount");
        }
        if (blank(row.getCurrency())) {
            missing.add("currency");
        }
        if (!missing.isEmpty()) {
            return new String[] { MISSING_FIELD, truncate("Missing " + String.join(", ", missing)) };
        }
        // case is ignored, as the file's currency check ignores it (PHEE-529)
        Currency currency = currency(row.getCurrency().trim().toUpperCase(Locale.ROOT));
        if (currency == null) {
            return new String[] { BAD_CURRENCY, truncate("Currency '" + row.getCurrency().trim() + "' is not an ISO 4217 code") };
        }
        // a plain decimal: BigDecimal also takes "1E+3" and "+10", which later steps may not
        String raw = row.getAmount().trim();
        if (!raw.matches("\\d+(\\.\\d+)?")) {
            return new String[] { BAD_AMOUNT, truncate("Amount '" + raw + "' is not a decimal number") };
        }
        BigDecimal amount = new BigDecimal(raw);
        if (amount.signum() <= 0) {
            return new String[] { BAD_AMOUNT, "Amount must be greater than zero" };
        }
        int places = currency.getDefaultFractionDigits();
        if (places >= 0 && amount.stripTrailingZeros().scale() > places) {
            return new String[] { BAD_AMOUNT, "Amount has more than " + places + " decimal places for " + currency.getCurrencyCode() };
        }
        String mode = row.getPaymentMode().trim();
        if (!knownMode.test(mode)) {
            return new String[] { UNKNOWN_MODE, truncate("Payment mode '" + mode + "' is not supported") };
        }
        Set<String> accepted = types.get(mode.toUpperCase(Locale.ROOT));
        String type = row.getPayeeIdentifierType().trim();
        if (accepted != null && !accepted.contains(type.toUpperCase(Locale.ROOT))) {
            return new String[] { BAD_IDENTIFIER_TYPE, truncate("Payee identifier type '" + type + "' is not accepted for " + mode) };
        }
        return null;
    }

    /** The ISO 4217 currency for a three-letter upper-case code, or null. */
    private static Currency currency(String code) {
        if (!code.matches("[A-Z]{3}")) {
            return null;
        }
        try {
            return Currency.getInstance(code);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }

    private static String truncate(String reason) {
        return reason.length() <= 100 ? reason : reason.substring(0, 97) + "...";
    }
}
