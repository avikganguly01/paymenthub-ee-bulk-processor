package org.mifos.processor.bulk.steps;

import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SUB_BATCH_CREATED;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SUB_BATCH_DETAILS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INIT_FAILURE_SUB_BATCHES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INIT_SUCCESS_SUB_BATCHES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYER_IDENTIFIER;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REQUEST_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.SPLITTING_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.SUB_BATCHES;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.schema.SubBatchEntity;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Amounts;
import org.springframework.stereotype.Service;

/**
 * Splits a batch file into sub-batch files, by payee bank and payment mode after an account lookup, else by size and
 * payment mode, and writes each row's sub-batch ID into the batch file.
 */
@Service
public class Splitting {

    private final BatchFiles files;
    private final int subBatchSize;
    private final boolean partyLookupEnabled;

    public Splitting(BatchFiles files, BatchFlowProperties config) {
        this.files = files;
        this.subBatchSize = config.splitting().subBatchSize();
        this.partyLookupEnabled = config.partylookup().enable();
    }

    public Map<String, Object> run(Map<String, Object> variables) {
        String file = (String) variables.get(FILE_NAME);
        List<Transaction> rows = files.rows(file);
        boolean byPayeeBank = partyLookupEnabled && Boolean.TRUE.equals(variables.get("batchAccountLookup"));
        Map<String, List<Transaction>> subBatches = new LinkedHashMap<>();
        if (byPayeeBank) {
            long withoutPayeeDfsp = rowsWithoutPayeeDfsp(rows);
            if (withoutPayeeDfsp > 0) {
                // a payee registered without a banking institution code: splitting by payee DFSP was an NPE (PHEE-507)
                throw new TryAgainException(withoutPayeeDfsp + " row(s) of " + file
                        + " have no payee DFSP: register their payees with a banking institution code");
            }
            // by payee bank and payment mode: a sub-batch takes its first row's mode, so CLOSEDLOOP and MOJALOOP rows
            // to
            // one bank in one sub-batch were all paid one way (PHEE-486)
            for (List<Transaction> group : byPayeeBankAndMode(rows)) {
                String subBatchId = UUID.randomUUID().toString();
                group.forEach(row -> row.setBatchId(subBatchId));
                subBatches.put(UUID.randomUUID() + "_sub-batch-" + group.get(0).getPayeeDfspId() + ".csv", group);
            }
        } else if (needsSplit(rows, subBatchSize)) {
            for (List<Transaction> group : subBatchesByMode(rows, subBatchSize)) {
                subBatches.put(UUID.randomUUID() + "_sub-batch-" + (subBatches.size() + 1) + ".csv", group);
            }
        }

        List<SubBatchEntity> details = new ArrayList<>();
        subBatches.forEach((name, group) -> {
            files.saveRows(name, group);
            details.add(entity(variables, name, group));
        });
        // the batch's file last: a run that stops before this leaves it as it was
        files.saveRows(file, rows);

        boolean created = byPayeeBank || !subBatches.isEmpty();
        return Map.of(SPLITTING_FAILED, false, SUB_BATCH_CREATED, created, SUB_BATCHES,
                created ? List.copyOf(subBatches.keySet()) : List.of(file), SUB_BATCH_DETAILS, details, INIT_SUCCESS_SUB_BATCHES, List.of(),
                INIT_FAILURE_SUB_BATCHES, List.of());
    }

    static SubBatchEntity entity(Map<String, Object> variables, String file, List<Transaction> rows) {
        BigDecimal total = Amounts.sum(rows);
        SubBatchEntity entity = new SubBatchEntity();
        entity.setAllEmptyAmount();
        entity.setBatchId((String) variables.get(BATCH_ID));
        entity.setSubBatchId(rows.get(0).getBatchId());
        entity.setRequestId((String) variables.get(REQUEST_ID));
        entity.setCorrelationId((String) variables.get(CLIENT_CORRELATION_ID));
        entity.setPayerFsp((String) variables.get(PAYER_IDENTIFIER));
        entity.setRegisteringInstitutionId((String) variables.get(REGISTERING_INSTITUTE_ID));
        // "" for a file without the column, as the sub-batch file has it
        entity.setPaymentMode(Objects.requireNonNullElse(rows.get(0).getPaymentMode(), ""));
        entity.setRequestFile(file);
        entity.setTotalTransactions((long) rows.size());
        entity.setOngoing((long) rows.size());
        entity.setTotalAmount(total);
        entity.setOngoingAmount(total);
        entity.setStartedAt(new Date());
        return entity;
    }

    /** Rows with no payee DFSP. Read back from the CSV, a missing DFSP is "" rather than null. */
    static long rowsWithoutPayeeDfsp(List<Transaction> transactions) {
        return transactions.stream().filter(transaction -> transaction.getPayeeDfspId() == null || transaction.getPayeeDfspId().isBlank())
                .count();
    }

    /**
     * The rows in sub-batches of {@code size}, each with a new sub-batch ID. The rows come from the CSV parsed by its
     * header. They were re-read from the file's raw lines and split on commas, by position: once a step had rewritten
     * the file (ordering does, and it's on by default), the values were quoted and the columns in another order, so
     * each request_id kept its quotes (and channel got them as X-CorrelationID), a note with a comma was cut, and
     * program short code, cycle and payee DFSP were read from the wrong columns (PHEE-507). It sets each row's batch ID
     * to its sub-batch's, as the payee-DFSP path does; the step then writes them back to the parent file too.
     */
    static List<List<Transaction>> subBatches(List<Transaction> transactions, int size) {
        if (size < 1) {
            // 0 looped until the heap ran out; a negative size threw IndexOutOfBounds
            throw new IllegalArgumentException("config.splitting.sub-batch-size must be 1 or more, not " + size);
        }
        List<List<Transaction>> subBatches = new ArrayList<>();
        for (int i = 0; i < transactions.size(); i += size) {
            String subBatchId = UUID.randomUUID().toString();
            List<Transaction> subBatch = new ArrayList<>(transactions.subList(i, Math.min(i + size, transactions.size())));
            subBatch.forEach(transaction -> transaction.setBatchId(subBatchId));
            subBatches.add(subBatch);
        }
        return subBatches;
    }

    /**
     * A row's payment mode, as compared for splitting: matched without case, as the configured modes are (and not
     * trimmed, as they aren't).
     */
    static String modeOf(Transaction transaction) {
        return transaction.getPaymentMode() == null ? "" : transaction.getPaymentMode().toUpperCase(Locale.ROOT);
    }

    /** The batch's payment modes. */
    static Set<String> modes(List<Transaction> transactions) {
        return transactions.stream().map(Splitting::modeOf).collect(Collectors.toCollection(LinkedHashSet::new));
    }

    /** The rows by payee bank and payment mode, in the order each first appears (PHEE-486). */
    static List<List<Transaction>> byPayeeBankAndMode(List<Transaction> transactions) {
        Map<List<String>, List<Transaction>> groups = new LinkedHashMap<>();
        for (Transaction transaction : transactions) {
            groups.computeIfAbsent(List.of(String.valueOf(transaction.getPayeeDfspId()), modeOf(transaction)), key -> new ArrayList<>())
                    .add(transaction);
        }
        return new ArrayList<>(groups.values());
    }

    /** Whether the batch is split: more rows than a sub-batch holds, or more than one payment mode (PHEE-486). */
    static boolean needsSplit(List<Transaction> transactions, int subBatchSize) {
        return transactions.size() > subBatchSize || modes(transactions).size() > 1;
    }

    /** Sub-batches of at most {@code size} rows, each of one payment mode (PHEE-486). */
    static List<List<Transaction>> subBatchesByMode(List<Transaction> transactions, int size) {
        List<List<Transaction>> subBatches = new ArrayList<>();
        for (String mode : modes(transactions)) {
            subBatches.addAll(subBatches(transactions.stream().filter(t -> mode.equals(modeOf(t))).toList(), size));
        }
        return subBatches;
    }
}
