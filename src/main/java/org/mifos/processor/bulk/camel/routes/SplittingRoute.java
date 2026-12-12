package org.mifos.processor.bulk.camel.routes;

import static org.mifos.processor.bulk.camel.config.CamelProperties.LOCAL_FILE_PATH;
import static org.mifos.processor.bulk.camel.config.CamelProperties.OVERRIDE_HEADER;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.RESULT_TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SERVER_FILE_NAME;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SERVER_SUB_BATCH_FILE_NAME_ARRAY;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SUB_BATCH_COUNT;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SUB_BATCH_CREATED;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SUB_BATCH_DETAILS;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SUB_BATCH_FILE_ARRAY;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.ZEEBE_VARIABLE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYER_IDENTIFIER;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REQUEST_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.SPLITTING_FAILED;

import com.fasterxml.jackson.databind.SequenceWriter;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.camel.LoggingLevel;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.schema.SubBatchEntity;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Amounts;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class SplittingRoute extends BaseRouteBuilder {

    private int subBatchSize;
    @Autowired
    private CsvMapper csvMapper;
    private boolean isPartyLookupEnabled;

    @Override
    @SuppressWarnings("unchecked")
    public void configure() throws Exception {

        /**
         * Base route for starting the splitting process. Refer below routes for more info 1.
         * direct:create-sub-batch-file 2. direct:upload-sub-batch-file
         */
        from(RouteId.SPLITTING.getValue()).id(RouteId.SPLITTING.getValue()).log("Starting route " + RouteId.SPLITTING.name())
                .to("direct:download-file").to("direct:get-transaction-array").to("direct:create-sub-batch-file").choice()
                .when(exchange -> exchange.getProperty(SUB_BATCH_CREATED, Boolean.class)).to("direct:upload-sub-batch-file").otherwise()
                .log("No sub batch created, so skipping upload").end().process(exchange -> exchange.setProperty(SPLITTING_FAILED, false));

        // Creates the sub-batch CSVs
        from("direct:create-sub-batch-file").id("direct:create-sub-batch-file").log("Creating sub-batch file").process(exchange -> {
            String filepath = exchange.getProperty(LOCAL_FILE_PATH, String.class);
            List<Transaction> transactionList = exchange.getProperty(TRANSACTION_LIST, List.class);
            List<String> subBatchFile = new ArrayList<>();
            long withoutPayeeDfsp = rowsWithoutPayeeDfsp(transactionList);
            if (isPartyLookupEnabled && Boolean.TRUE.equals(exchange.getProperty("batchAccountLookup")) && withoutPayeeDfsp > 0) {
                // a payee registered without a banking institution code: splitting by payee DFSP was an NPE (PHEE-507)
                throw new IllegalStateException(withoutPayeeDfsp + " row(s) of " + filepath
                        + " have no payee DFSP: register their payees with a banking institution code");
            }
            Set<String> distinctPayeeIds = transactionList.stream().map(Transaction::getPayeeDfspId).collect(Collectors.toSet());
            logger.info("Payee id {}", distinctPayeeIds);
            logger.info("Number of payeeId {}", distinctPayeeIds.size());
            Boolean isBatchAccountLookupEnabled = (Boolean) exchange.getProperty("batchAccountLookup");
            if (isPartyLookupEnabled && isBatchAccountLookupEnabled) {
                Map<String, List<Transaction>> subBatchIdMap = new HashMap<>();
                List<String> subBatchIdList = new ArrayList<>();
                Map<Transaction, String> transactionBatchMap = new HashMap<>();
                // by payee bank and payment mode: a sub-batch takes its first row's mode, so CLOSEDLOOP and MOJALOOP
                // rows to one bank in one sub-batch were all paid one way (PHEE-486)
                for (List<Transaction> transactionsForPayee : byPayeeBankAndMode(transactionList)) {
                    String payeeId = transactionsForPayee.get(0).getPayeeDfspId();

                    String subBatchId = UUID.randomUUID().toString();

                    // Assign batch IDs to transactions and store in a map for easy lookup
                    transactionsForPayee.forEach(transaction -> {
                        transaction.setBatchId(subBatchId);
                        transactionBatchMap.put(transaction, subBatchId);
                    });

                    // Create CSV file for the current payee
                    String filename = UUID.randomUUID() + "_sub-batch-" + payeeId + ".csv";
                    logger.info("Created sub-batch with file name {}", filename);
                    CsvSchema csvSchema = csvMapper.schemaFor(Transaction.class).withHeader();
                    File file = new File(filename);
                    try (SequenceWriter writer = csvMapper.writerWithSchemaFor(Transaction.class).with(csvSchema).writeValues(file)) {
                        writer.writeAll(transactionsForPayee);
                    }
                    subBatchFile.add(filename);
                }
                // Set properties
                transactionList.forEach(transaction -> transaction.setBatchId(transactionBatchMap.get(transaction)));
                exchange.setProperty(RESULT_TRANSACTION_LIST, transactionList);
                exchange.setProperty(TRANSACTION_LIST, transactionList);
            } else {
                if (!needsSplit(transactionList, subBatchSize)) {
                    exchange.setProperty(SUB_BATCH_CREATED, false);
                    exchange.setProperty(SERVER_SUB_BATCH_FILE_NAME_ARRAY, new ArrayList<String>());
                    logger.info("Skipping creating sub batch, as batch size is less than configured sub-batch size");
                    return;
                }

                int subBatchCount = 1;
                CsvSchema csvSchema = csvMapper.schemaFor(Transaction.class);
                csvSchema = csvSchema.withHeader();
                for (List<Transaction> subBatchTransactions : subBatchesByMode(transactionList, subBatchSize)) {
                    String filename = UUID.randomUUID() + "_" + "sub-batch-" + subBatchCount + ".csv";
                    logger.info("SubBatch Id {}", subBatchTransactions.get(0).getBatchId());

                    // Write the list of Transactions to the file
                    File file = new File(filename);
                    try (SequenceWriter writer = csvMapper.writer(csvSchema).writeValues(file)) {
                        writer.writeAll(subBatchTransactions);
                    } catch (IOException e) {
                        // it was logged and the file name used anyway, so a missing sub-batch was uploaded (PHEE-507)
                        throw new UncheckedIOException("Could not write sub-batch file " + filename, e);
                    }
                    logger.info("Created sub-batch with file name {}", filename);
                    subBatchFile.add(filename); // Ensure this list is declared and accessible
                    subBatchCount++;
                }
            }
            exchange.setProperty(SUB_BATCH_FILE_ARRAY, subBatchFile);
            exchange.setProperty(SUB_BATCH_COUNT, subBatchFile.size());
            exchange.setProperty(SUB_BATCH_CREATED, true);
            exchange.setProperty(SERVER_SUB_BATCH_FILE_NAME_ARRAY, new ArrayList<String>());
        }).log("updating orignal").setProperty(LOCAL_FILE_PATH, exchangeProperty(SERVER_FILE_NAME))
                .setProperty(OVERRIDE_HEADER, constant(true)) // default header in CSV file will be used
                .to("direct:update-file-v2").to("direct:upload-file");

        // Iterate through each CSVs of sub-batches and uploads in cloud
        from("direct:upload-sub-batch-file").id("direct:upload-sub-batch-file").log("Starting upload of sub-batch file")
                .loopDoWhile(exchange -> exchange.getProperty(SUB_BATCH_FILE_ARRAY, List.class).size() > 0).process(exchange -> {
                    List<String> subBatchFile = exchange.getProperty(SUB_BATCH_FILE_ARRAY, List.class);
                    String localFilePath = subBatchFile.remove(0);
                    exchange.setProperty(LOCAL_FILE_PATH, localFilePath);
                    exchange.setProperty(SUB_BATCH_FILE_ARRAY, subBatchFile);
                    logger.debug("Local file path: {}", localFilePath);
                    logger.debug("Sub batch file array: {}, ", subBatchFile);
                }).log(LoggingLevel.DEBUG, "LOCAL_FILE_PATH: ${exchangeProperty." + LOCAL_FILE_PATH + "}")
                .to("direct:generate-sub-batch-entity").log("direct:generate-sub-batch-entity completed").to("direct:upload-file")
                .process(exchange -> {
                    String serverFilename = exchange.getProperty(SERVER_FILE_NAME, String.class);
                    List<String> serverSubBatchFile = exchange.getProperty(SERVER_SUB_BATCH_FILE_NAME_ARRAY, List.class);
                    serverSubBatchFile.add(serverFilename);
                    exchange.setProperty(SERVER_SUB_BATCH_FILE_NAME_ARRAY, serverSubBatchFile);
                    logger.debug("Server subbatch filename array: {}", serverSubBatchFile);
                });

        // generate subBatchEntityDetails, make sure [LOCAL_FILE_PATH] has the absolute sub batch file path
        from("direct:generate-sub-batch-entity").id("direct:generate-sub-batch-entity").log("Generating sub batch entity")
                .to("direct:get-transaction-array").process(exchange -> {
                    @SuppressWarnings("unchecked")
                    List<Transaction> transactionList = (List<Transaction>) exchange.getProperty(TRANSACTION_LIST, List.class);
                    @SuppressWarnings("unchecked")
                    Map<String, Object> zeebeVariables = (Map<String, Object>) exchange.getProperty(ZEEBE_VARIABLE, Map.class);
                    String serverFileName = exchange.getProperty(LOCAL_FILE_PATH, String.class);

                    logger.info("Generating sub batch entity for file {}", serverFileName);
                    if (transactionList.isEmpty()) {
                        logger.info("Transaction list is empty");
                        return;
                    }

                    BigDecimal totalAmount = Amounts.sum(transactionList);

                    SubBatchEntity subBatchEntity = getDefaultSubBatchEntity();
                    subBatchEntity.setBatchId((String) zeebeVariables.get(BATCH_ID));
                    subBatchEntity.setSubBatchId(transactionList.get(0).getBatchId());
                    subBatchEntity.setRequestId((String) zeebeVariables.get(REQUEST_ID));
                    subBatchEntity.setCorrelationId((String) zeebeVariables.get(CLIENT_CORRELATION_ID));
                    subBatchEntity.setPayerFsp((String) zeebeVariables.get(PAYER_IDENTIFIER));
                    subBatchEntity.setRegisteringInstitutionId((String) zeebeVariables.get(REGISTERING_INSTITUTE_ID));
                    subBatchEntity.setPaymentMode(transactionList.get(0).getPaymentMode());
                    subBatchEntity.setRequestFile(serverFileName);
                    subBatchEntity.setTotalTransactions((long) transactionList.size());
                    subBatchEntity.setOngoing((long) transactionList.size());
                    subBatchEntity.setTotalAmount(totalAmount);
                    subBatchEntity.setOngoingAmount(totalAmount);
                    subBatchEntity.setStartedAt(new Date(System.currentTimeMillis()));

                    logger.debug("SubBatchEntity: {}", objectMapper.writeValueAsString(subBatchEntity));
                    // update the sub batch details array
                    List<SubBatchEntity> subBatchEntityList = exchange.getProperty(SUB_BATCH_DETAILS, List.class);
                    subBatchEntityList.add(subBatchEntity);
                    exchange.setProperty(SUB_BATCH_DETAILS, subBatchEntityList);
                    logger.debug("generate-sub-batch-entity route end: {}", objectMapper.writeValueAsString(subBatchEntityList));
                });
    }

    private SubBatchEntity getDefaultSubBatchEntity() {
        SubBatchEntity subBatchEntity = new SubBatchEntity();
        subBatchEntity.setAllEmptyAmount();
        return subBatchEntity;
    }

    /** Rows with no payee DFSP. Read back from the CSV, a missing DFSP is "" rather than null. */
    static long rowsWithoutPayeeDfsp(List<Transaction> transactions) {
        return transactions.stream().filter(transaction -> transaction.getPayeeDfspId() == null || transaction.getPayeeDfspId().isBlank())
                .count();
    }

    /**
     * The rows in sub-batches of {@code size}, each with a new sub-batch ID. The rows come from the CSV parsed by its
     * header (direct:get-transaction-array). They were re-read from the file's raw lines and split on commas, by
     * position: once a step had rewritten the file (ordering does, and it's on by default), the values were quoted and
     * the columns in another order, so each request_id kept its quotes (and channel got them as X-CorrelationID), a
     * note with a comma was cut, and program short code, cycle and payee DFSP were read from the wrong columns
     * (PHEE-507). It sets each row's batch ID to its sub-batch's, as the payee-DFSP path does; the route then writes
     * them back to the parent file too.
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
        return transactions.stream().map(SplittingRoute::modeOf).collect(Collectors.toCollection(LinkedHashSet::new));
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

    /** Settings from {@link BatchFlowProperties} (PHEE-547: these were {@code @Value} fields). */
    @Autowired
    void useBatchFlowProperties(BatchFlowProperties config) {
        this.subBatchSize = config.splitting().subBatchSize();
        this.isPartyLookupEnabled = config.partylookup().enable();
    }
}
