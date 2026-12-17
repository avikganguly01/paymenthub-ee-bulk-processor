package org.mifos.processor.bulk.utility;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.mifos.processor.bulk.schema.Transaction;

/**
 * The batch-level payer and currency that GovStack's getAuthorization() asks the payer's bank about (PHEE-493): the
 * rows' one currency, and their one payer. Intake already refuses a file with more than one currency (PHEE-529), but a
 * non-programme file can name a payer per row; then there is no single payer, and its fields are null.
 */
public record BatchPayer(String identifierType, String identifier, String currency) {

    public static BatchPayer of(List<Transaction> rows) {
        Set<String> currencies = new LinkedHashSet<>();
        Set<List<String>> payers = new LinkedHashSet<>();
        for (Transaction row : rows == null ? List.<Transaction>of() : rows) {
            if (hasText(row.getCurrency())) {
                currencies.add(row.getCurrency().trim().toUpperCase(Locale.ROOT));
            }
            // a row with no payer can't be paid from any account: it doesn't make the batch's payer ambiguous
            if (hasText(row.getPayerIdentifier())) {
                payers.add(List.of(trim(row.getPayerIdentifierType()), row.getPayerIdentifier().trim()));
            }
        }
        String currency = currencies.size() == 1 ? currencies.iterator().next() : null;
        if (payers.size() != 1) {
            return new BatchPayer(null, null, currency);
        }
        List<String> payer = payers.iterator().next();
        return new BatchPayer(payer.get(0).isEmpty() ? null : payer.get(0), payer.get(1), currency);
    }

    private static boolean hasText(String value) {
        return value != null && !value.isBlank();
    }

    private static String trim(String value) {
        return value == null ? "" : value.trim();
    }
}
