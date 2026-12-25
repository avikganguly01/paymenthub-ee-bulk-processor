package org.mifos.processor.bulk.steps;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ORDERED_BY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ORDERING_FAILED;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.schema.Transaction;
import org.springframework.stereotype.Service;

/** Puts the rows of a batch file that have the same value in the configured field next to each other. */
@Service
public class Ordering {

    private final BatchFiles files;
    private final boolean enabled;
    private final String field;

    public Ordering(BatchFiles files, BatchFlowProperties config) {
        this.files = files;
        this.enabled = config.ordering().enable();
        this.field = config.ordering().field();
    }

    public Map<String, Object> run(Map<String, Object> variables) {
        if (!enabled) {
            return Map.of();
        }
        String file = (String) variables.get(FILE_NAME);
        files.saveRows(file, order(files.rows(file), field));
        return Map.of(ORDERING_FAILED, false, ORDERED_BY, field);
    }

    /** The rows grouped by {@code field}, groups in order of first appearance, rows in their original order. */
    static List<Transaction> order(List<Transaction> transactions, String field) {
        Map<String, List<Transaction>> groups = transactions.stream().collect(
                Collectors.groupingBy(transaction -> String.valueOf(key(transaction, field)), LinkedHashMap::new, Collectors.toList()));
        List<Transaction> ordered = new ArrayList<>(transactions.size());
        groups.values().forEach(ordered::addAll);
        return ordered;
    }

    /**
     * The value to group by. ConfigurationValidator accepts the camelCase field names (paymentMode, requestId, ...),
     * but this matched snake_case ones, so every valid field but id, amount, currency and note fell through to the
     * payment mode. Both spellings are accepted now, for every field the validator allows.
     */
    private static Object key(Transaction transaction, String field) {
        return switch (field == null ? "" : field.replace("_", "").toLowerCase(Locale.ROOT)) {
            case "id" -> transaction.getId();
            case "requestid" -> transaction.getRequestId();
            case "accountnumber" -> transaction.getAccountNumber();
            case "amount" -> transaction.getAmount();
            case "currency" -> transaction.getCurrency();
            case "note" -> transaction.getNote();
            case "payeridentifiertype" -> transaction.getPayerIdentifierType();
            case "payeridentifier" -> transaction.getPayerIdentifier();
            case "payeeidentifiertype" -> transaction.getPayeeIdentifierType();
            case "payeeidentifier" -> transaction.getPayeeIdentifier();
            case "programshortcode" -> transaction.getProgramShortCode();
            case "cycle" -> transaction.getCycle();
            case "payeedfspid" -> transaction.getPayeeDfspId();
            case "batchid" -> transaction.getBatchId();
            default -> transaction.getPaymentMode();
        };
    }
}
