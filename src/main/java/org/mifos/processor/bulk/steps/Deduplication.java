package org.mifos.processor.bulk.steps;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.DE_DUPLICATION_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.DUPLICATE_TRANSACTION_COUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FAILED_TRANSACTION_FILE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.schema.Transaction;
import org.springframework.stereotype.Service;

/** Moves each repeated payment of a batch file to the file {@code duplicate_transaction_<file>}. */
@Service
public class Deduplication {

    private final BatchFiles files;

    public Deduplication(BatchFiles files) {
        this.files = files;
    }

    public Map<String, Object> run(Map<String, Object> variables) {
        String file = (String) variables.get(FILE_NAME);
        String duplicatesFile = "duplicate_transaction_" + file;
        Set<List<String>> seen = new HashSet<>();
        List<Transaction> kept = new ArrayList<>();
        List<Transaction> duplicates = new ArrayList<>();
        for (Transaction row : files.rows(file)) {
            if (seen.add(payment(row))) {
                kept.add(row);
            } else {
                row.setNote("Duplicate transaction.");
                duplicates.add(row);
            }
        }
        if (!duplicates.isEmpty()) {
            // the batch's file last: until it is stored, a second run finds the same duplicates
            files.saveRows(duplicatesFile, duplicates);
            files.saveRows(file, kept);
        } else if (files.exists(duplicatesFile)) {
            // an earlier run of this step has moved them already
            duplicates = files.rows(duplicatesFile);
        }
        if (duplicates.isEmpty()) {
            return Map.of(DE_DUPLICATION_FAILED, false, DUPLICATE_TRANSACTION_COUNT, 0);
        }
        return Map.of(DE_DUPLICATION_FAILED, false, DUPLICATE_TRANSACTION_COUNT, duplicates.size(), FAILED_TRANSACTION_FILE,
                duplicatesFile);
    }

    /**
     * What makes two rows the same payment. A missing value counts as an empty one, which is what it is once the file
     * has been rewritten.
     */
    private static List<String> payment(Transaction row) {
        return List.of(Objects.toString(row.getPayeeIdentifier(), ""), Objects.toString(row.getPayeeIdentifierType(), ""),
                Objects.toString(row.getAmount(), ""), Objects.toString(row.getCurrency(), ""));
    }
}
