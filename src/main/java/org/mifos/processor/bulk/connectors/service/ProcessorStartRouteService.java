package org.mifos.processor.bulk.connectors.service;

import static org.mifos.processor.bulk.camel.config.CamelProperties.BATCH_REQUEST_TYPE;
import static org.mifos.processor.bulk.camel.config.CamelProperties.CONTENT_TYPE;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PLATFORM_TENANT_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PROGRAM_BATCH_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PROGRAM_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PROGRAM_INSTITUTION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.IS_UPDATED;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PROGRAM_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PROGRAM_INSTITUTION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.RESULT_TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TENANT_NAME;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_URL;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CURRENCY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.IS_FILE_VALID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.NOTE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYEE_DFSP_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYER_IDENTIFIER_TYPE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYER_IDENTIFIER_VALUE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PHASES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PHASE_COUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PROGRAM_BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PROGRAM_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PURPOSE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REQUEST_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TOTAL_AMOUNT;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.camel.Exchange;
import org.json.JSONObject;
import org.mifos.processor.bulk.camel.routes.ProcessorStartRoute;
import org.mifos.processor.bulk.config.BudgetAccountConfig;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.config.RegisteringInstitutionConfig;
import org.mifos.processor.bulk.file.FileTransferService;
import org.mifos.processor.bulk.properties.ApplicationProperties;
import org.mifos.processor.bulk.properties.CsvProperties;
import org.mifos.processor.bulk.properties.PollingApiProperties;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.BatchCurrencies;
import org.mifos.processor.bulk.utility.BatchPayer;
import org.mifos.processor.bulk.utility.PhaseUtils;
import org.mifos.processor.bulk.zeebe.ZeebeProcessStarter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

@Service
public class ProcessorStartRouteService {

    private final Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    private ProcessorStartRoute processorStartRoute;

    @Autowired
    @Qualifier("awsStorage")
    private FileTransferService fileTransferService;

    @Autowired
    private ZeebeProcessStarter zeebeProcessStarter;

    @Autowired
    private PhaseUtils phaseUtils;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private BudgetAccountConfig budgetAccountConfig;

    private String bucketName;

    private int csvSize;

    private String pollApiPath;

    private String pollApiTimer;

    public void validateFileSyncResponse(Exchange exchange) throws IOException {
        String fileName = exchange.getIn().getHeader(FILE_NAME, String.class);
        File file = new File(fileName);

        // check the file structure
        int fileSize = (int) file.length();
        if (fileSize > csvSize) {
            processorStartRoute.setErrorResponse(exchange, 400, "File too big",
                    "The file uploaded is too big. Please upload a file and try again.");
        } else if (!processorStartRoute.verifyCsv(file)) {
            processorStartRoute.setErrorResponse(exchange, 400, "Invalid file structure",
                    "The file uploaded contains wrong structure. Please upload correct file columns and try again.");
        } else {
            BatchCurrencies.Rejection rejection = BatchCurrencies.check(file, processorStartRoute.rowChecksEnabled());
            String allRejected = rejection == null ? processorStartRoute.allRowsRejected(fileName) : null;
            if (rejection != null) {
                processorStartRoute.setErrorResponse(exchange, 400, rejection.error(), rejection.description());
            } else if (allRejected != null) {
                processorStartRoute.setErrorResponse(exchange, 400, "No valid rows", allRejected);
            } else {
                logger.debug("Filename: {}", fileName);
                processorStartRoute.setResponse(exchange, 200);
            }
        }
    }

    public void validateTenant(Exchange exchange) {
        String tenantName = exchange.getIn().getHeader(HEADER_PLATFORM_TENANT_ID, String.class);
        // validation is disabled for now
        /*
         * if (tenantName == null || tenantName.isEmpty() || !tenants.contains(tenantName)) { throw new
         * Exception("Invalid tenant value."); }
         */
        exchange.setProperty(TENANT_NAME, tenantName);
        exchange.getIn().setHeader(CONTENT_TYPE, "application/json;charset=UTF-8");
    }

    /**
     * Exchange property set when {@link #startBatchProcessCsv} couldn't start the workflow: the caller keeps its 500
     * and is not sent a polling path for a batch that doesn't exist (PHEE-552 review).
     */
    public static final String WORKFLOW_NOT_STARTED = "workflowNotStarted";

    public void pollingOutput(Exchange exchange) {
        if (Boolean.TRUE.equals(exchange.getProperty(WORKFLOW_NOT_STARTED, Boolean.class))) {
            return;
        }
        JSONObject json = new JSONObject();
        String pollingPath = String.format("%s%s", pollApiPath, exchange.getProperty(BATCH_ID));
        json.put("PollingPath", pollingPath);
        json.put("SuggestedCallbackSeconds", pollApiTimer);
        exchange.getIn().setBody(json.toString());
        exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 202);
    }

    public void executeBatch(Exchange exchange) {
        String filename = exchange.getIn().getHeader("filename", String.class);
        String requestId = exchange.getIn().getHeader("X-CorrelationID", String.class);
        String purpose = exchange.getIn().getHeader("Purpose", String.class);
        String type = exchange.getIn().getHeader("Type", String.class);
        String clientCorrelationId = exchange.getIn().getHeader(HEADER_CLIENT_CORRELATION_ID, String.class);
        String registeringInstitutionId = exchange.getIn().getHeader(HEADER_REGISTERING_INSTITUTE_ID, String.class);
        logger.info("registeringInstitutionId {}", registeringInstitutionId);
        String programId = exchange.getIn().getHeader(HEADER_PROGRAM_ID, String.class);
        String callbackUrl = exchange.getIn().getHeader("X-CallbackURL", String.class);
        exchange.setProperty(FILE_NAME, filename);
        exchange.setProperty(REQUEST_ID, requestId);
        exchange.setProperty(PURPOSE, purpose);
        exchange.setProperty(BATCH_REQUEST_TYPE, type);
        exchange.setProperty(CLIENT_CORRELATION_ID, clientCorrelationId);
        exchange.setProperty(REGISTERING_INSTITUTE_ID, registeringInstitutionId);
        exchange.setProperty(PROGRAM_ID, programId);
        exchange.setProperty(CALLBACK, callbackUrl);
        exchange.setProperty(PROGRAM_BATCH_ID, exchange.getIn().getHeader(HEADER_PROGRAM_BATCH_ID, String.class));
        exchange.setProperty(PROGRAM_INSTITUTION_ID, exchange.getIn().getHeader(HEADER_PROGRAM_INSTITUTION_ID, String.class));
    }

    public void startBatchProcessRaw(Exchange exchange) {
        JSONObject response = new JSONObject();
        response.put("batch_id", UUID.randomUUID().toString());
        response.put("request_id", UUID.randomUUID().toString());
        response.put("status", "queued");
        exchange.getIn().setBody(response.toString());
    }

    @SuppressWarnings("unchecked")
    public void updateIncomingData(Exchange exchange) {
        String registeringInstituteId = exchange.getProperty(REGISTERING_INSTITUTE_ID, String.class);
        String programId = exchange.getProperty(PROGRAM_ID, String.class);
        // a crediting batch handed to this bank (PHEE-486): it pays from the programme's account at this bank, named
        // by the institution the hand-off carries
        String programBatchId = exchange.getProperty(PROGRAM_BATCH_ID, String.class);
        boolean handedOff = StringUtils.hasText(programBatchId);
        if (handedOff) {
            registeringInstituteId = exchange.getProperty(PROGRAM_INSTITUTION_ID, String.class);
        }
        logger.debug("Inst id: {}, prog id: {}", registeringInstituteId, programId);

        if (!(StringUtils.hasText(registeringInstituteId) && StringUtils.hasText(programId))) {
            // this will make sure the file is not updated since there is no update in data
            logger.debug("InstitutionId or programId is null");
            exchange.setProperty(IS_UPDATED, false);
            return;
        }

        List<Transaction> transactionList = exchange.getProperty(TRANSACTION_LIST, List.class);
        logger.debug("Size: {}", transactionList.size());

        RegisteringInstitutionConfig registeringInstitutionConfig = budgetAccountConfig.getByRegisteringInstituteId(registeringInstituteId);

        if (registeringInstitutionConfig == null) {
            logger.debug("No budget-account configuration for registering institution {}", registeringInstituteId);
            exchange.setProperty(IS_UPDATED, false);
            return;
        }

        Program program = registeringInstitutionConfig.getByProgramId(programId);
        if (program == null) {
            // this will make sure the file is not updated since there is no update in data
            logger.debug("Program is null");
            exchange.setProperty(IS_UPDATED, false);
            return;
        }

        Program.Account account = handedOff ? program.accountAt(exchange.getProperty(TENANT_NAME, String.class), registeringInstituteId)
                : new Program.Account(program.getIdentifierType(), program.getIdentifierValue());
        if (account == null) {
            // each row then keeps its payer and is refused where it posts (the payer isn't this bank's customer)
            logger.warn("Programme {} of {} has no account at {} (budget-account banks): crediting batch from {} keeps its payers",
                    programId, registeringInstituteId, exchange.getProperty(TENANT_NAME), programBatchId);
            exchange.setProperty(IS_UPDATED, false);
            return;
        }

        List<Transaction> resultTransactionList = new ArrayList<>();

        transactionList.forEach(transaction -> {
            transaction.setPayerIdentifierType(account.getIdentifierType());
            transaction.setPayerIdentifier(account.getIdentifierValue());
            resultTransactionList.add(transaction);
            // the transaction holds the payer and the payee: its id only; personal data stays out of the log
            // (PHEE-515)
            logger.debug("Txn: row {} (request {})", transaction.getId(), transaction.getRequestId());
        });

        exchange.setProperty(RESULT_TRANSACTION_LIST, resultTransactionList);
        exchange.setProperty(IS_UPDATED, true);
        exchange.setProperty(PROGRAM_NAME, program.getName());
        exchange.setProperty(PAYER_IDENTIFIER_TYPE, account.getIdentifierType());
        exchange.setProperty(PAYER_IDENTIFIER_VALUE, account.getIdentifierValue());
    }

    public void startBatchProcessCsv(Exchange exchange) throws IOException {
        String fileName = exchange.getProperty(FILE_NAME, String.class);
        String requestId = exchange.getProperty(REQUEST_ID, String.class);
        String purpose = exchange.getProperty(PURPOSE, String.class);
        String batchId = exchange.getProperty(BATCH_ID, String.class);
        String callbackUrl = exchange.getProperty(CALLBACK, String.class);
        String payeeDfspId = exchange.getProperty(PAYEE_DFSP_ID, String.class);
        String note = null;

        if (purpose == null || purpose.isEmpty()) {
            purpose = "test payment";
        }

        logger.debug("\n\n Filename: {}", fileName);
        logger.debug("\n\n BatchId: {} ", batchId);

        File file = new File(fileName);
        file.setWritable(true);
        file.setReadable(true);

        logger.debug("File absolute path: {}", file.getAbsolutePath());

        boolean verifyData = processorStartRoute.verifyData(file);
        logger.debug("Data verification result {}", verifyData);
        if (!verifyData) {
            note = "Invalid data in file data processing stopped";
        }

        String nm = fileTransferService.uploadFile(file, bucketName);

        logger.debug("File uploaded {}", nm);

        // extracting and setting callback Url
        exchange.setProperty(CALLBACK_URL, callbackUrl);

        List<Integer> phases = phaseUtils.getValues();
        logger.debug(phases.toString());

        Map<String, Object> variables = new HashMap<>();
        variables.put(BATCH_ID, batchId);
        variables.put(FILE_NAME, fileName);
        variables.put(REQUEST_ID, requestId);
        variables.put(PURPOSE, purpose);
        variables.put(TENANT_ID, exchange.getProperty(TENANT_NAME));
        variables.put(CALLBACK, callbackUrl);
        variables.put(PHASES, phases);
        variables.put(PHASE_COUNT, phases.size());
        variables.put(NOTE, note);
        variables.put(CLIENT_CORRELATION_ID, exchange.getProperty(CLIENT_CORRELATION_ID));
        variables.put(PROGRAM_NAME, exchange.getProperty(PROGRAM_NAME));
        variables.put(PAYER_IDENTIFIER_TYPE, exchange.getProperty(PAYER_IDENTIFIER_TYPE));
        variables.put(PAYER_IDENTIFIER_VALUE, exchange.getProperty(PAYER_IDENTIFIER_VALUE));
        // the batch's payer and currency, which the payer's bank authorizes against (PHEE-493): a programme's account
        // when one is set above, else the rows' one payer; left unset when the rows name more than one
        BatchPayer batchPayer = BatchPayer.of(exchange.getProperty(TRANSACTION_LIST, List.class));
        if (exchange.getProperty(PAYER_IDENTIFIER_VALUE) == null && batchPayer.identifier() != null) {
            variables.put(PAYER_IDENTIFIER_TYPE, batchPayer.identifierType());
            variables.put(PAYER_IDENTIFIER_VALUE, batchPayer.identifier());
        }
        if (batchPayer.currency() != null) {
            variables.put(CURRENCY, batchPayer.currency());
        }
        variables.put(REGISTERING_INSTITUTE_ID, exchange.getProperty(REGISTERING_INSTITUTE_ID));
        variables.put(IS_FILE_VALID, true);
        // rows the intake checks left out (PHEE-490): counted as failed and reported to the source like the payees the
        // account lookup leaves out (PHEE-542)
        Object intakeRejected = exchange.getProperty(ProcessorStartRoute.INTAKE_REJECTED);
        if (intakeRejected instanceof List<?> rejected && !rejected.isEmpty()) {
            variables.put(REJECTED_PAYEES, rejected);
        }
        variables.put(PAYEE_DFSP_ID, payeeDfspId);
        // set on a crediting batch handed to this tenant to pay, which init-sub-batch then pays here (PHEE-486)
        variables.put(PROGRAM_BATCH_ID, exchange.getProperty(PROGRAM_BATCH_ID));
        // forwarded with a CLOSEDLOOP hand-off, so the paying bank pays from this programme's account there (PHEE-486)
        variables.put(PROGRAM_ID, exchange.getProperty(PROGRAM_ID));
        // the batch's exact total, so the authorization step has an amount when no party lookup ran (PHEE-531)
        Object totalAmount = exchange.getProperty(TOTAL_AMOUNT);
        if (totalAmount != null) {
            variables.put(TOTAL_AMOUNT, new BigDecimal(totalAmount.toString()).toPlainString());
        }
        processorStartRoute.setConfigProperties(variables);

        // names only: the values include payer and payee identifiers (PHEE-515), and the callback URL may carry
        // a token
        logger.info("Zeebe variables published: {}", variables.keySet());

        JSONObject response = new JSONObject();
        // Check if GovStack mode (registeringInstituteId is set) to select appropriate workflow
        String registeringInstituteId = exchange.getProperty(REGISTERING_INSTITUTE_ID, String.class);
        String flowType = StringUtils.hasText(registeringInstituteId) ? "batch-transactions-govstack" : "batch-transactions";
        logger.info("Selecting workflow flow type: {} (registeringInstituteId: {})", flowType, registeringInstituteId);
        String bpmn = processorStartRoute.getWorkflowForTenant(exchange.getProperty(TENANT_NAME).toString(), flowType);

        try {
            String tenantSpecificWorkflowId = bpmn.replace("{dfspid}", exchange.getProperty(TENANT_NAME).toString());
            logger.info("Tenant specific workflow id: {}", tenantSpecificWorkflowId);

            String txnId = zeebeProcessStarter.startZeebeWorkflow(tenantSpecificWorkflowId, "", variables);
            if (txnId == null || txnId.isEmpty()) {
                workflowNotStarted(exchange, response, "Issue in starting the zeebe workflow, check the zeebe configuration");
            } else {
                response.put("batch_id", batchId);
                response.put("request_id", requestId);
                response.put("status", "queued");
            }
        } catch (ClientStatusException c) {
            logger.error("Got ClientStatusException : {}", c.getMessage());
            throw c;
        } catch (Exception e) {
            logger.error("Unable to start the batch workflow", e);
            workflowNotStarted(exchange, response, e.getLocalizedMessage());
        }

        exchange.getIn().setBody(response.toString());
    }

    private static void workflowNotStarted(Exchange exchange, JSONObject response, String developerMessage) {
        response.put("errorCode", 500);
        response.put("errorDescription", "Unable to start zeebe workflow");
        response.put("developerMessage", developerMessage);
        exchange.setProperty(WORKFLOW_NOT_STARTED, true);
        exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 500);
    }

    /** From {@link ApplicationProperties} (PHEE-547: this was an {@code @Value} field). */
    @Autowired
    void useApplicationProperties(ApplicationProperties app) {
        this.bucketName = app.bucketName();
    }

    /**
     * From {@link CsvProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a subclass's
     * can't override it.
     */
    @Autowired
    void useCsvPropertiesForProcessorStartRouteService(CsvProperties csv) {
        this.csvSize = csv.size();
    }

    /**
     * From {@link PollingApiProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a
     * subclass's can't override it.
     */
    @Autowired
    void usePollingApiPropertiesForProcessorStartRouteService(PollingApiProperties pollingApi) {
        this.pollApiPath = pollingApi.path();
        this.pollApiTimer = pollingApi.timer();
    }
}
