package org.mifos.processor.bulk.camel.routes;

import static org.mifos.processor.bulk.camel.config.CamelProperties.BATCH_ID_HEADER;
import static org.mifos.processor.bulk.camel.config.CamelProperties.EXTERNAL_ENDPOINT;
import static org.mifos.processor.bulk.camel.config.CamelProperties.EXTERNAL_ENDPOINT_FAILED;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HANDED_OFF;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PROGRAM_BATCH_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.IS_PAYMENT_MODE_VALID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.LOCAL_FILE_PATH;
import static org.mifos.processor.bulk.camel.config.CamelProperties.OVERRIDE_HEADER;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYMENT_MODE_TYPE;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PROGRAM_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REQUEST_MODE;
import static org.mifos.processor.bulk.camel.config.CamelProperties.RESULT_TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SERVER_FILE_NAME;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SUB_BATCH_ENTITY;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TENANT_NAME;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST_ELEMENT;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST_LENGTH;
import static org.mifos.processor.bulk.camel.config.CamelProperties.ZEEBE_VARIABLE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETED_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.DEBULKINGDFSPID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FAILED_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INIT_SUB_BATCH_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ONGOING_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYEE_DFSP_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYMENT_MODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PROGRAM_BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PURPOSE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REQUEST_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.RESULT_FILE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TOTAL_AMOUNT;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.ProducerTemplate;
import org.mifos.processor.bulk.closedloop.BankAccounts;
import org.mifos.processor.bulk.closedloop.ClosedLoopBanks;
import org.mifos.processor.bulk.closedloop.HandOffChecks;
import org.mifos.processor.bulk.config.BudgetAccountConfig;
import org.mifos.processor.bulk.config.ExternalApiPayloadConfig;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.mifos.processor.bulk.config.PaymentModeType;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.config.RegisteringInstitutionConfig;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.properties.ChannelProperties;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.SubBatchEntity;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.schema.TransactionResult;
import org.mifos.processor.bulk.utility.Tenants;
import org.mifos.processor.bulk.utility.Utils;
import org.mifos.processor.bulk.zeebe.BpmnConfig;
import org.mifos.processor.bulk.zeebe.ZeebeProcessStarter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class InitSubBatchRoute extends BaseRouteBuilder {

    @Autowired
    private ZeebeProcessStarter zeebeProcessStarter;

    @Autowired
    private BpmnConfig bpmnConfig;

    @Autowired
    private PaymentModeConfiguration paymentModeConfiguration;

    @Autowired
    private ExternalApiPayloadConfig externalApiPayloadConfig;

    /**
     * The mode whose request and endpoint pay a handed-off crediting batch's rows (PHEE-486): channel's transfer
     * request, which runs this tenant's payer flow. Each row keeps its own mode in the request's {@code paymentMode}
     * extension, so the flow pays a CLOSEDLOOP row on-us only.
     */
    static final String HANDED_OFF_REQUEST_MODE = "MOJALOOP";

    /**
     * BULK modes a paying bank pays itself when the batch is handed to it: only these. Another BULK mode with
     * {@code X-Program-Batch-ID} is handled as its configuration says (PHEE-486).
     */
    static final Set<String> ON_US_ONLY_MODES = Set.of("CLOSEDLOOP");

    @Autowired
    private Tenants configuredTenants;

    @Autowired
    private ClosedLoopBanks closedLoopBanks;

    @Autowired
    private BankAccounts bankAccounts;

    @Autowired
    private BudgetAccountConfig budgetAccountConfig;

    @Autowired
    private ProducerTemplate producerTemplate;

    private String channelURL;

    private boolean isPartyLookupEnabled;

    @Override
    @SuppressWarnings("unchecked")
    public void configure() throws Exception {

        /**
         * Base route for kicking off init sub batch logic. Performs below tasks. 1. Downloads the csv form cloud. 2.
         * Builds the [Transaction] array using [direct:get-transaction-array] route. 3. Loops through each transaction
         * and start the respective workflow
         */
        from(RouteId.INIT_SUB_BATCH.getValue()).id(RouteId.INIT_SUB_BATCH.getValue()).log("Starting route " + RouteId.INIT_SUB_BATCH.name())
                .to("direct:download-file").to("direct:get-transaction-array").to("direct:start-workflow-step1");

        // crates the zeebe variables map and starts the workflow by calling >> direct:start-workflow-step2
        from("direct:start-workflow-step1").id("direct:start-flow-step1").log("Starting route direct:start-flow-step1")
                .process(exchange -> {
                    List<Transaction> transactionList = exchange.getProperty(TRANSACTION_LIST, List.class);

                    Map<String, Object> variables = exchange.getProperty(ZEEBE_VARIABLE, Map.class);
                    variables.put(BATCH_ID, exchange.getProperty(BATCH_ID));
                    variables.put(FILE_NAME, exchange.getProperty(SERVER_FILE_NAME));
                    variables.put(REQUEST_ID, exchange.getProperty(REQUEST_ID));
                    variables.put(PURPOSE, exchange.getProperty(PURPOSE));
                    variables.put(TOTAL_AMOUNT, exchange.getProperty(TOTAL_AMOUNT));
                    variables.put(ONGOING_AMOUNT, exchange.getProperty(ONGOING_AMOUNT));
                    variables.put(FAILED_AMOUNT, exchange.getProperty(FAILED_AMOUNT));
                    variables.put(COMPLETED_AMOUNT, exchange.getProperty(COMPLETED_AMOUNT));
                    variables.put(RESULT_FILE, String.format("Result_%s", exchange.getProperty(SERVER_FILE_NAME)));

                    exchange.setProperty(ZEEBE_VARIABLE, variables);
                    exchange.setProperty(PAYMENT_MODE, transactionList.get(0).getPaymentMode());
                    exchange.setProperty(HANDED_OFF, isHandedOff(variables));
                    exchange.setProperty(PROGRAM_BATCH_ID, isHandedOff(variables) ? variables.get(PROGRAM_BATCH_ID).toString() : null);

                }).to("direct:start-workflow-step2");

        from("direct:start-workflow-step2").id("direct:start-flow-step2").log("Starting route direct:start-flow-step2")
                .to("direct:validate-payment-mode").choice()
                // if invalid payment mode
                .when(exchangeProperty(IS_PAYMENT_MODE_VALID).isEqualTo(false)).to("direct:payment-mode-missing")
                .setProperty(INIT_SUB_BATCH_FAILED, constant(true))
                // else
                .otherwise().to("direct:start-workflow-step3").endChoice();

        from("direct:start-workflow-step3").id("direct:start-flow-step3").log("Starting route direct:start-flow-step3").choice()
                // if type of payment mode is bulk
                .when(exchangeProperty(PAYMENT_MODE_TYPE).isEqualTo(PaymentModeType.BULK)).process(exchange -> {
                    String paymentMode = exchange.getProperty(PAYMENT_MODE, String.class);
                    PaymentModeMapping mapping = paymentModeConfiguration.getByMode(paymentMode);

                    String tenantName = exchange.getProperty(TENANT_NAME, String.class);
                    Map<String, Object> variables = exchange.getProperty(ZEEBE_VARIABLE, Map.class);
                    variables.put(PAYMENT_MODE, paymentMode);
                    // Only files split by party lookup (SplittingRoute, batchAccountLookup) are named
                    // <uuid>_sub-batch-<payeeDfspId>.csv; count-split files are <uuid>_sub-batch-<n>.csv, where the
                    // same regex would yield "1", "2", ... as the payee DFSP id.
                    boolean splitByPartyLookup = isPartyLookupEnabled && !Boolean.TRUE.equals(variables.get(PARTY_LOOKUP_FAILED))
                            && Boolean.TRUE.equals(variables.get("batchAccountLookup"));
                    // the variables are the job's, kept from sub-batch to sub-batch: a name that doesn't give the payee
                    // bank mustn't leave the previous sub-batch's, which handed the rows to the wrong bank (PHEE-486)
                    variables.remove(PAYEE_DFSP_ID);
                    if (splitByPartyLookup) {
                        String filename = exchange.getProperty(SERVER_FILE_NAME).toString();
                        String regex = ".*_sub-batch-([\\w-]+)\\.csv"; // payee DFSP Id for sub batch are extracted from
                                                                       // the sub batch file name
                        Pattern pattern = Pattern.compile(regex);
                        Matcher matcher = pattern.matcher(filename);

                        if (matcher.matches()) {
                            String payeeDfspId = matcher.group(1);
                            logger.info("Payee DFSP Id {}", payeeDfspId);
                            variables.put(PAYEE_DFSP_ID, payeeDfspId);
                        } else {
                            logger.warn("Sub-batch file {} doesn't name its payee bank", filename);
                        }
                    }
                    String payeeBank = splitByPartyLookup ? (String) variables.get(PAYEE_DFSP_ID) : null;
                    String handOffTo = handOffTenant(payeeBank, mapping.getDebulkingDfspid(), tenantName, configuredTenants);
                    if (payeeBank != null && !payeeBank.equals(handOffTo)) {
                        logger.warn(
                                "Payee bank {} is not a tenant of this Payment Hub: its crediting batch goes to {}, which refuses each row",
                                payeeBank, handOffTo);
                    }
                    variables.put(DEBULKINGDFSPID, handOffTo);
                    String handOffFile = exchange.getProperty(SERVER_FILE_NAME, String.class);
                    if (isOnUsOnly(paymentMode) && !Boolean.TRUE.equals(exchange.getProperty(HANDED_OFF, Boolean.class))
                            && closedLoopBanks.isChecksEnabled()) {
                        handOffFile = checkBeforeHandOff(exchange, variables, handOffTo);
                        if (handOffFile == null) {
                            exchange.setProperty(INIT_SUB_BATCH_FAILED, false); // every row rejected and recorded
                            return;
                        }
                    }
                    zeebeProcessStarter.startZeebeWorkflow(
                            Utils.getBulkConnectorBpmnName(mapping.getEndpoint(), mapping.getId().toLowerCase(), tenantName),
                            handOffVariables(variables, handOffFile));
                    exchange.setProperty(INIT_SUB_BATCH_FAILED, false);
                })
                // if type of payment mode is payment todo // else case or else if case ?
                // The loop reuses one exchange, so the flag starts false here and only a failed call sets it.
                .otherwise().setProperty(INIT_SUB_BATCH_FAILED, constant(false))
                .loop(simple("${exchangeProperty." + TRANSACTION_LIST_LENGTH + "}")).process(exchange -> {
                    int index = exchange.getProperty(Exchange.LOOP_INDEX, Integer.class);
                    List<Transaction> transactionList = exchange.getProperty(TRANSACTION_LIST, List.class);
                    Transaction transaction = transactionList.get(index);

                    exchange.setProperty(REQUEST_ID, transaction.getRequestId());
                    // a handed-off crediting batch pays its bank's own customers (PHEE-486)
                    exchange.setProperty(PAYEE_DFSP_ID,
                            Boolean.TRUE.equals(exchange.getProperty(HANDED_OFF, Boolean.class))
                                    ? exchange.getProperty(TENANT_NAME, String.class)
                                    : transaction.getPayeeDfspId());
                    logger.info("REQUEST_ID: {}", transaction.getRequestId());
                    exchange.setProperty(TRANSACTION_LIST_ELEMENT, transaction);
                }).setHeader("Platform-TenantId", exchangeProperty(TENANT_NAME))
                .setHeader("X-PayeeDFSP-ID", exchangeProperty(PAYEE_DFSP_ID)).to("direct:dynamic-payload-setter")
                .to("direct:external-api-call").to("direct:external-api-response-handler").end() // end loop block
                .endChoice();

        from("direct:dynamic-payload-setter").id("direct:runtime-payload-test").log("Starting route direct:runtime-payload-test")
                .process(exchange -> {
                    String mode = requestMode(exchange);
                    Function<Exchange, String> localPayloadVariable = externalApiPayloadConfig.getApiPayloadSetter(mode);
                    logger.info("MODE FOR API CALL : {}", mode);
                    logger.info("localPayloadVariable: {}", localPayloadVariable);
                    exchange.setProperty("body", localPayloadVariable.apply(exchange));
                })
                // this payload variable returns the body for respective payment modes
                .setBody(simple("${exchangeProperty.body}"));

        // Called once per transaction in the loop above. A non-200 marks the whole sub-batch as failed; a later 200
        // must not clear it, or only the last transaction's status would count.
        from("direct:external-api-response-handler").id("direct:external-api-response-handler")
                .log("Starting route direct:external-api-response-handler").choice()
                .when(header(Exchange.HTTP_RESPONSE_CODE).isNotEqualTo(200)).process(exchange -> {
                    logger.warn("Transaction {} failed with HTTP status {}, INIT_SUB_BATCH_FAILED is true",
                            exchange.getProperty(REQUEST_ID), exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE));
                    exchange.setProperty(INIT_SUB_BATCH_FAILED, true);
                }).endChoice();

        from("direct:payment-mode-missing").id("direct:payment-mode-missing").log("Starting route direct:payment-mode-missing")
                .process(exchange -> {
                    String serverFileName = exchange.getProperty(SERVER_FILE_NAME, String.class);
                    String resultFile = String.format("Result_%s", serverFileName);

                    List<Transaction> transactionList = exchange.getProperty(TRANSACTION_LIST, List.class);
                    List<TransactionResult> transactionResultList = updateTransactionStatusToFailed(transactionList);
                    exchange.setProperty(RESULT_TRANSACTION_LIST, transactionResultList);
                    exchange.setProperty(RESULT_FILE, resultFile);
                })
                // setting localfilepath as result file to make sure result file is uploaded
                .setProperty(LOCAL_FILE_PATH, exchangeProperty(RESULT_FILE)).setProperty(OVERRIDE_HEADER, constant(true))
                .process(exchange -> {
                    logger.info("A1 {}", exchange.getProperty(RESULT_FILE));
                    logger.info("A2 {}", exchange.getProperty(LOCAL_FILE_PATH));
                    logger.info("A3 {}", exchange.getProperty(OVERRIDE_HEADER));
                }).to("direct:update-result-file").to("direct:upload-file");

        from("direct:external-api-call").id("direct:external-api-call").log("Starting route direct:external-api-call").process(exchange -> {
            String paymentMode = requestMode(exchange);
            PaymentModeMapping mapping = paymentModeConfiguration.getByMode(paymentMode);
            if (mapping == null) {
                exchange.setProperty(EXTERNAL_ENDPOINT_FAILED, true);
                logger.info("Failed to get the payment mode config, check the configuration for payment mode");
            } else {
                exchange.setProperty(EXTERNAL_ENDPOINT_FAILED, false);
                exchange.setProperty(EXTERNAL_ENDPOINT, mapping.getEndpoint());
                logger.info("Got the config with routing to endpoint {}", mapping.getEndpoint());
            }
        }).choice().when(exchangeProperty(EXTERNAL_ENDPOINT_FAILED).isEqualTo(false))
                .log(LoggingLevel.DEBUG, "Making API call to endpoint ${exchangeProperty.extEndpoint}")
                .setHeader(Exchange.CONTENT_TYPE, constant("application/json")).choice()
                .when(exchange -> exchange.getProperty(SUB_BATCH_ENTITY, SubBatchEntity.class) != null)
                .log("Sub batch entity is not null, hence passing subBatchId while calling channel API").process(exchange -> {
                    SubBatchEntity subBatchEntity = exchange.getProperty(SUB_BATCH_ENTITY, SubBatchEntity.class);
                    exchange.getIn().setHeader(BATCH_ID_HEADER, subBatchEntity.getSubBatchId());
                }).otherwise().log("Sub batch entity is null, hence passing batchId while calling channel API")
                .setHeader(BATCH_ID_HEADER, simple("${exchangeProperty." + BATCH_ID + "}")).endChoice()
                .setHeader(HEADER_CLIENT_CORRELATION_ID, simple("${exchangeProperty." + REQUEST_ID + "}"))
                .setHeader(HEADER_REGISTERING_INSTITUTE_ID, simple("${exchangeProperty." + HEADER_REGISTERING_INSTITUTE_ID + "}"))
                .process(InitSubBatchRoute::setProgramBatchHeader).process(exchange -> {
                    // names only: the properties hold the transaction list (payers and payees) (PHEE-515)
                    log.debug("Exchange properties: {}", exchange.getProperties().keySet());
                })

                .toD(channelURL + "${exchangeProperty.extEndpoint}" + "?bridgeEndpoint=true&throwExceptionOnFailure=false")
                .log(LoggingLevel.DEBUG, "Response body: ${body}").otherwise().endChoice();

        from("direct:validate-payment-mode").id("direct:validate-payment-mode").log("Starting route direct:validate-payment-mode")
                .process(exchange -> {
                    String paymentMde = exchange.getProperty(PAYMENT_MODE, String.class);
                    PaymentModeMapping mapping = paymentModeConfiguration.getByMode(paymentMde);
                    if (mapping == null) {
                        exchange.setProperty(IS_PAYMENT_MODE_VALID, false);
                    } else if (mapping.getType() == PaymentModeType.BULK && isOnUsOnly(paymentMde)
                            && Boolean.TRUE.equals(exchange.getProperty(HANDED_OFF, Boolean.class))) {
                        // a crediting batch handed to this tenant to pay (PHEE-486): its rows are paid here,
                        // each through this tenant's payer flow, never handed off again
                        PaymentModeMapping request = paymentModeConfiguration.getByMode(HANDED_OFF_REQUEST_MODE);
                        if (request == null || request.getType() != PaymentModeType.PAYMENT) {
                            logger.error("Can't pay handed-off {} batch {}: payment mode {} isn't configured as a PAYMENT mode", paymentMde,
                                    exchange.getProperty(BATCH_ID), HANDED_OFF_REQUEST_MODE);
                            exchange.setProperty(IS_PAYMENT_MODE_VALID, false);
                        } else {
                            exchange.setProperty(IS_PAYMENT_MODE_VALID, true);
                            exchange.setProperty(PAYMENT_MODE_TYPE, PaymentModeType.PAYMENT);
                            exchange.setProperty(REQUEST_MODE, HANDED_OFF_REQUEST_MODE);
                        }
                    } else {
                        exchange.setProperty(IS_PAYMENT_MODE_VALID, true);
                        exchange.setProperty(PAYMENT_MODE_TYPE, mapping.getType());
                        exchange.setProperty(REQUEST_MODE, paymentMde);
                    }
                });
    }

    /**
     * The mode whose request and endpoint the rows are sent with: set by direct:validate-payment-mode, else the rows'
     * own.
     */
    static String requestMode(Exchange exchange) {
        String requestMode = exchange.getProperty(REQUEST_MODE, String.class);
        return requestMode == null ? exchange.getProperty(PAYMENT_MODE, String.class) : requestMode;
    }

    /**
     * Checks a programme role's CLOSEDLOOP sub-batch before it's handed to the bank that pays it (PHEE-486): each
     * payee's account at that bank, then the programme's funds there ({@link HandOffChecks}). Rejected rows are added
     * to {@code rejectedPayees}, so they're recorded as failed with their reasons and the source's callback lists them,
     * and the rows left are written to a file of their own, {@code checked_<sub-batch file>}. The sub-batch file stays
     * as it was, so a job that runs again checks the same rows and records the same rejections: overwriting it lost
     * them when the job ran again before it completed.
     *
     * @return the file to hand off, or null when every row was rejected
     */
    @SuppressWarnings("unchecked")
    private String checkBeforeHandOff(Exchange exchange, Map<String, Object> variables, String bank) {
        List<Transaction> rows = exchange.getProperty(TRANSACTION_LIST, List.class);
        String institution = text(variables.get(REGISTERING_INSTITUTE_ID));
        Program programme = programmeOf(institution, text(variables.get(PROGRAM_ID)));
        Program.Account account = programme == null ? null : programme.accountAt(bank, institution);
        String subBatchFile = exchange.getProperty(SERVER_FILE_NAME, String.class);
        HandOffChecks.Result result = HandOffChecks.check(rows, bank, programme, account, bankAccounts);
        if (result.rejected().isEmpty()) {
            return subBatchFile;
        }
        // filed under their sub-batch: under the batch they were counted twice, once there and once in the sub-batch's
        // figures, which keep the rows it was split with when it's never handed off
        SubBatchEntity subBatch = exchange.getProperty(SUB_BATCH_ENTITY, SubBatchEntity.class);
        List<RejectedPayee> rejected = subBatch == null || subBatch.getSubBatchId() == null ? result.rejected()
                : result.rejected().stream().map(r -> r.inSubBatch(subBatch.getSubBatchId())).toList();
        variables.put(REJECTED_PAYEES, withRejected(variables.get(REJECTED_PAYEES), rejected, objectMapper));
        logger.info("CLOSEDLOOP sub-batch {} for {}: {} of {} rows rejected before the hand-off", exchange.getProperty(SERVER_FILE_NAME),
                bank, result.rejected().size(), rows.size());
        if (result.payable().isEmpty()) {
            return null;
        }
        String checkedFile = checkedFileName(subBatchFile);
        exchange.setProperty(TRANSACTION_LIST, result.payable());
        exchange.setProperty(LOCAL_FILE_PATH, checkedFile);
        exchange.setProperty(OVERRIDE_HEADER, true);
        producerTemplate.send("direct:update-file", exchange);
        producerTemplate.send("direct:upload-file", exchange);
        exchange.setProperty(SERVER_FILE_NAME, subBatchFile); // upload-file set it to the checked file
        if (exchange.getException() != null) {
            throw new IllegalStateException("The checked sub-batch file couldn't be written", exchange.getException());
        }
        return checkedFile;
    }

    /**
     * The file a sub-batch's checked rows are handed off in: a prefix, so the name still ends
     * {@code _sub-batch-<bank>.csv}, which the importer and connector-bulk read the payee bank from.
     */
    public static String checkedFileName(String subBatchFile) {
        return "checked_" + subBatchFile;
    }

    /**
     * The hand-off workflow's variables: the batch's, with the file it hands off, and without {@code rejectedPayees},
     * which the batch records; in the hand-off's workflow they'd be recorded a second time.
     */
    public static Map<String, Object> handOffVariables(Map<String, Object> variables, String handOffFile) {
        Map<String, Object> handOff = new java.util.HashMap<>(variables);
        handOff.remove(REJECTED_PAYEES);
        if (handOffFile != null) {
            handOff.put(FILE_NAME, handOffFile);
        }
        return handOff;
    }

    /** The programme a batch pays for, from {@code budget-account}; null for a batch that isn't a programme's. */
    private Program programmeOf(String institution, String programId) {
        if (institution == null || programId == null) {
            return null;
        }
        RegisteringInstitutionConfig config = budgetAccountConfig.getByRegisteringInstituteId(institution);
        return config == null ? null : config.getByProgramId(programId);
    }

    /**
     * The batch's rejected payees with these added, one per row: a row already listed is replaced by its new rejection.
     * The earlier ones as the account lookup recorded them.
     */
    public static List<RejectedPayee> withRejected(Object earlier, List<RejectedPayee> added, ObjectMapper objectMapper) {
        Map<String, RejectedPayee> byRow = new java.util.LinkedHashMap<>();
        if (earlier != null) {
            objectMapper.convertValue(earlier, new TypeReference<List<RejectedPayee>>() {}).forEach(r -> byRow.put(r.instructionID(), r));
        }
        added.forEach(r -> byRow.put(r.instructionID(), r));
        return new ArrayList<>(byRow.values());
    }

    private static String text(Object value) {
        return value == null || value.toString().isBlank() ? null : value.toString();
    }

    /**
     * A handed-off row goes to channel with its programme batch, which channel keys a row's payment by in place of the
     * sub-batch. A hand-off started twice pays the same rows in two crediting batches with their own sub-batch IDs, and
     * keyed by those every row was paid twice (PHEE-486). Removed for any other row.
     */
    static void setProgramBatchHeader(Exchange exchange) {
        String programBatchId = exchange.getProperty(PROGRAM_BATCH_ID, String.class);
        if (programBatchId == null || programBatchId.isBlank()) {
            exchange.getIn().removeHeader(HEADER_PROGRAM_BATCH_ID);
        } else {
            exchange.getIn().setHeader(HEADER_PROGRAM_BATCH_ID, programBatchId);
        }
    }

    /** True for a crediting batch handed to this tenant to pay: its intake carried {@code X-Program-Batch-ID}. */
    static boolean isHandedOff(Map<String, Object> variables) {
        Object programBatchId = variables.get(PROGRAM_BATCH_ID);
        return programBatchId != null && !programBatchId.toString().isBlank();
    }

    /** True for a mode a paying bank pays only on-us, itself, when the batch is handed to it. */
    public static boolean isOnUsOnly(String paymentMode) {
        return paymentMode != null && ON_US_ONLY_MODES.contains(paymentMode.trim().toUpperCase(Locale.ROOT));
    }

    /**
     * The tenant a BULK sub-batch is handed to (PHEE-486): its payee bank when the split was by payee bank and that
     * bank is a tenant here, else the mode's configured {@code debulking-dfspid}, else this tenant. It was always the
     * configured one, so every crediting batch went to the same tenant whatever bank its payees were at. A payee bank
     * that isn't a tenant here would refuse the hand-off as a whole; at the fallback tenant each row is refused with
     * its reason instead (the payee isn't its customer, and a CLOSEDLOOP row never goes off-us).
     */
    public static String handOffTenant(String payeeBank, String configured, String tenant, Tenants tenants) {
        if (payeeBank != null && !payeeBank.isBlank() && tenants.isConfigured(payeeBank)) {
            return payeeBank;
        }
        return configured == null ? tenant : configured;
    }

    // update Transactions status to failed
    private List<TransactionResult> updateTransactionStatusToFailed(List<Transaction> transactionList) {
        List<TransactionResult> transactionResultList = new ArrayList<>();
        for (Transaction transaction : transactionList) {
            TransactionResult transactionResult = Utils.mapToResultDTO(transaction);
            transactionResult.setErrorCode("404");
            transactionResult.setErrorDescription("Payment mode not configured");
            transactionResult.setStatus("Failed");
            transactionResultList.add(transactionResult);
        }

        return transactionResultList;
    }

    /** Settings from {@link BatchFlowProperties} (PHEE-547: these were {@code @Value} fields). */
    @Autowired
    void useBatchFlowProperties(BatchFlowProperties config) {
        this.isPartyLookupEnabled = config.partylookup().enable();
    }

    /**
     * From {@link ChannelProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a
     * subclass's can't override it.
     */
    @Autowired
    void useChannelPropertiesForInitSubBatchRoute(ChannelProperties channel) {
        this.channelURL = channel.hostname();
    }
}
