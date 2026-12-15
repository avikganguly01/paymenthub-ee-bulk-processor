package org.mifos.processor.bulk.utility;

import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvParser;
import java.io.File;
import java.io.IOException;
import java.util.Currency;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;

/**
 * Checks a batch file's currencies at intake. A batch holds one currency: its totals only mean something in one, and
 * the operations database stores one per batch, as a three-letter code (PHEE-529). The rows' valid ISO 4217 currencies
 * must all be the same one (compared ignoring case). A row with a missing or invalid currency doesn't refuse the file:
 * the row checks leave it out and report it ({@code RowValidation}, PHEE-490).
 *
 * <p>
 * It also reads every row with a CSV parser, so a row that doesn't parse (an unquoted comma, an unterminated quote) is
 * rejected here, with its line number. That failure used to surface later as an exception the intake didn't handle, and
 * the caller got 200 with an empty body and no batch.
 * </p>
 *
 * <p>
 * Its own {@link CsvMapper}: a static check with no Spring dependency, so it can be unit-tested on a file.
 * </p>
 */
public final class BatchCurrencies {

    private static final CsvMapper CSV = new CsvMapper();

    /** Why a file is refused: the error information and description of the 400 answer. */
    public record Rejection(String error, String description) {
    }

    private BatchCurrencies() {}

    /** Null when the file's currencies are acceptable; otherwise why not. Rows are checked one by one (PHEE-490). */
    public static Rejection check(File file) {
        return check(file, true);
    }

    /**
     * Null when the file's currencies are acceptable; otherwise why not.
     *
     * @param rowsChecked
     *            whether the row checks run ({@code config.row-validation.enabled}): they leave out a row with a
     *            missing or invalid currency; when they don't run, such a row refuses the file, as before (PHEE-529)
     */
    public static Rejection check(File file, boolean rowsChecked) {
        int line = 1;
        try (MappingIterator<String[]> rows = CSV.readerFor(String[].class).with(CsvParser.Feature.WRAP_AS_ARRAY).readValues(file)) {
            if (!rows.hasNext()) {
                return new Rejection("Invalid file structure", "The file is empty.");
            }
            String[] header = rows.next();
            int column = indexOf(header, "currency");
            if (column < 0) {
                return new Rejection("Invalid file structure", "The file has no currency column.");
            }
            Set<String> currencies = new TreeSet<>();
            while (rows.hasNext()) {
                line++;
                String[] row = rows.next();
                if (row.length == 1 && row[0].isBlank()) {
                    continue; // a blank line
                }
                if (row.length != header.length) {
                    return new Rejection("Invalid file structure",
                            "Line " + line + " has " + row.length + " values; the header has " + header.length + ".");
                }
                String currency = row[column].trim().toUpperCase(Locale.ROOT);
                // a row with no currency, or one that isn't ISO 4217, is left out by the row checks and reported; the
                // rest of the batch goes on (PHEE-490)
                if (isIsoCode(currency)) {
                    currencies.add(currency);
                } else if (!rowsChecked) {
                    return currency.isEmpty() ? new Rejection("Invalid currency", "Line " + line + " has no currency.")
                            : new Rejection("Invalid currency",
                                    "Line " + line + ": " + row[column].trim() + " isn't an ISO 4217 currency code.");
                }
            }
            if (currencies.size() > 1) {
                return new Rejection("Mixed currencies", "The file has amounts in more than one currency (" + String.join(", ", currencies)
                        + "). A batch must be in one currency: send one file per currency.");
            }
            return null;
        } catch (IOException | RuntimeException e) {
            // Jackson reports a malformed row as an unchecked RuntimeJsonMappingException from hasNext()
            return new Rejection("Invalid file structure", "Line " + line + " can't be read: " + e.getMessage());
        }
    }

    private static int indexOf(String[] header, String name) {
        for (int i = 0; i < header.length; i++) {
            if (name.equals(header[i].trim())) {
                return i;
            }
        }
        return -1;
    }

    private static boolean isIsoCode(String code) {
        if (code.length() != 3) {
            return false;
        }
        try {
            Currency.getInstance(code);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
