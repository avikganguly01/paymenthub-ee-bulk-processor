package org.mifos.processor.bulk.intake;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PROGRAM_BATCH_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PROGRAM_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_PROGRAM_INSTITUTION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PROGRAM_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.APPROVAL_ENABLED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.AUTHORIZATION_ENABLED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_AGGREGATE_ENABLED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BULK_NOTIF_FAILURE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BULK_NOTIF_SUCCESS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_THRESHOLD;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_THRESHOLD_CHECK_ENABLED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CURRENCY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.DE_DUPLICATION_ENABLE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FORMATTING_ENABLED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_PLATFORM_TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.IS_FILE_VALID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MAX_CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MAX_STATUS_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MERGE_ENABLED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.NOTE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ORDERING_ENABLED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_ENABLED;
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
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.SPLITTING_ENABLED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.THRESHOLD_DELAY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TOTAL_AMOUNT;

import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.io.Reader;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import lombok.extern.slf4j.Slf4j;
import org.apache.tika.Tika;
import org.json.JSONObject;
import org.mifos.processor.bulk.config.BudgetAccountConfig;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.config.RegisteringInstitutionConfig;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.file.FileTransferService;
import org.mifos.processor.bulk.properties.ApplicationProperties;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.properties.CallbackProperties;
import org.mifos.processor.bulk.properties.CsvProperties;
import org.mifos.processor.bulk.properties.PollingApiProperties;
import org.mifos.processor.bulk.properties.RowValidationProperties;
import org.mifos.processor.bulk.properties.TenantImplementation;
import org.mifos.processor.bulk.properties.TenantImplementationProperties;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Amounts;
import org.mifos.processor.bulk.utility.BatchCurrencies;
import org.mifos.processor.bulk.utility.BatchPayer;
import org.mifos.processor.bulk.utility.CsvWriter;
import org.mifos.processor.bulk.utility.Headers;
import org.mifos.processor.bulk.utility.PhaseUtils;
import org.mifos.processor.bulk.utility.RowValidation;
import org.mifos.processor.bulk.utility.Utils;
import org.mifos.processor.bulk.zeebe.ZeebeProcessStarter;
import org.mifos.processor.bulk.zeebe.worker.WorkerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

/**
 * Starts a batch from an uploaded file that is saved locally. Both upload endpoints go through it, so a file is checked
 * the same way whichever one it came in by (PHEE-552).
 */
@Slf4j
@Service
public class BatchIntake {

    @Autowired
    @Qualifier("awsStorage")
    private FileTransferService storage;
    @Autowired
    private ZeebeProcessStarter zeebe;
    @Autowired
    private CsvMapper csvMapper;
    @Autowired
    private PaymentModeConfiguration paymentModes;
    @Autowired(required = false)
    private RowValidationProperties rowValidation;
    @Autowired
    private BudgetAccountConfig budgetAccounts;
    @Autowired
    private TenantImplementationProperties tenantFlows;
    @Autowired
    private WorkerConfig workers;
    @Autowired
    private PhaseUtils phaseUtils;
    @Autowired
    private ApplicationProperties application;
    @Autowired
    private BatchFlowProperties batchFlow;
    @Autowired
    private CallbackProperties callback;
    @Autowired
    private CsvProperties csv;
    @Autowired
    private PollingApiProperties pollingApi;

    /** A programme's account that pays all rows of a batch. */
    record Payer(String programName, String identifierType, String identifier) {
    }

    /** Checks the uploaded file, stores it and starts the batch's workflow. */
    public CamelApiResponse start(Headers request) {
        String fileName = text(request, FILE_NAME);
        try {
            // no answer is a failure too
            return Objects.requireNonNull(checkAndStart(request));
        } catch (ClientStatusException e) {
            throw new ClientStatusException(Status.FAILED_PRECONDITION, e);
        } catch (Exception e) {
            // the class only: a parser's message quotes the file
            log.error("Batch intake of {} failed: {}", fileName, e.getClass().getSimpleName());
            JSONObject error = new JSONObject();
            error.put("errorInformation", "Batch not started");
            error.put("errorDescription", "The batch could not be started; nothing was queued");
            error.put("errorCode", 500);
            return new CamelApiResponse(error.toString(), 500);
        } finally {
            // the upload to the bucket deletes it; this is for a batch that didn't get that far
            if (fileName != null) {
                new File(fileName).delete();
            }
        }
    }

    CamelApiResponse checkAndStart(Headers request) throws IOException {
        File file = new File(text(request, FILE_NAME));
        CamelApiResponse checked = validateFileSyncResponse(file);
        if (checked.getStatus() != 200) {
            return checked;
        }
        RowValidation.Outcome outcome = checkRows(file);
        List<Transaction> rows = outcome.kept();
        BigDecimal total = Amounts.sum(rows);
        Payer payer = updateIncomingData(request, rows);
        if (payer != null) {
            CsvWriter.writeToCsv(rows, Transaction.class, csvMapper, true, file.getPath());
        }
        String note = everyRowHasEveryColumn(file) ? null : "Invalid data in file data processing stopped";
        storage.uploadFile(file, application.bucketName());

        String batchId = UUID.randomUUID().toString();
        Map<String, Object> variables = variables(request, rows, payer);
        variables.put(BATCH_ID, batchId);
        variables.put(NOTE, note);
        // the batch's exact total, so the authorization step has an amount when no party lookup ran (PHEE-531)
        variables.put(TOTAL_AMOUNT, total.toPlainString());
        // rows the intake checks left out (PHEE-490): counted as failed and reported to the source like the payees the
        // account lookup leaves out (PHEE-542)
        List<RejectedPayee> rejected = outcome.rejected();
        if (!rejected.isEmpty()) {
            variables.put(REJECTED_PAYEES, rejected);
        }
        return pollingOutput(batchId, startWorkflow(request, batchId, variables));
    }

    /** 200 when the file as a whole can be used, else the 400 that says why not. */
    CamelApiResponse validateFileSyncResponse(File file) throws IOException {
        if (file.getName().isEmpty()) {
            return refusal(file, "File not uploaded",
                    "There was no fie uploaded with the request. " + "Please upload a file and try again.");
        }
        if (!"text/csv".equalsIgnoreCase(new Tika().detect(file.getName()))) {
            return refusal(file, "Broken file",
                    "The file uploaded is broken as it has a different extension. " + "Please upload a csv file and try again.");
        }
        if ((int) file.length() > csv.size()) {
            return refusal(file, "File too big", "The file uploaded is too big. Please upload a file and try again.");
        }
        if (!hasKnownColumns(file)) {
            return refusal(file, "Invalid file structure",
                    "The file uploaded contains wrong structure. Please upload correct file columns and try again.");
        }
        BatchCurrencies.Rejection rejection = BatchCurrencies.check(file, rowChecksEnabled());
        if (rejection != null) {
            return refusal(file, rejection.error(), rejection.description());
        }
        String allRejected = allRowsRejected(file.getPath());
        if (allRejected != null) {
            return refusal(file, "No valid rows", allRejected);
        }
        return new CamelApiResponse(null, 200);
    }

    private static CamelApiResponse refusal(File file, String information, String description) {
        // not the description: it can quote rows
        log.error("Batch file {} refused: {}", file.getName(), information);
        JSONObject json = new JSONObject();
        json.put("Error Information: ", information);
        json.put("Error Description : ", description);
        return new CamelApiResponse(json.toString(), 400);
    }

    private boolean hasKnownColumns(File file) throws IOException {
        try (BufferedReader reader = new BufferedReader(new FileReader(file, UTF_8))) {
            String header = reader.readLine();
            return header == null || csv.columnNames().containsAll(List.of(header.split(",")));
        }
    }

    /** By splitting at commas, so a quoted comma and an empty last value count against the row. */
    private boolean everyRowHasEveryColumn(File file) throws IOException {
        try (BufferedReader reader = new BufferedReader(new FileReader(file, UTF_8))) {
            return reader.lines().skip(1).allMatch(line -> line.split(",").length == csv.columnNames().size());
        }
    }

    /**
     * Checks every row ({@link RowValidation}) before anything reads the amounts: a row that fails is taken out of the
     * file and reported with the batch's rejected payees, and the rest of the batch goes on (PHEE-490). A malformed
     * amount used to fail the whole upload.
     */
    RowValidation.Outcome checkRows(File file) throws IOException {
        if (!rowChecksEnabled()) {
            return new RowValidation.Outcome(read(file), List.of());
        }
        RowValidation.Outcome outcome = checked(read(file));
        if (!outcome.rejected().isEmpty()) {
            log.info("Row validation left out {} of {} rows", outcome.rejected().size(), outcome.rejected().size() + outcome.kept().size());
            CsvWriter.writeToCsv(outcome.kept(), Transaction.class, csvMapper, true, file.getPath());
        }
        return outcome;
    }

    private boolean rowChecksEnabled() {
        return rowValidation != null && rowValidation.enabled();
    }

    /**
     * Why the file is refused when the row checks would leave none of its rows (up to five rows' reasons), or null.
     * Such a file is answered 400 at once: started, it would be a batch with nothing to pay (PHEE-490).
     */
    String allRowsRejected(String path) throws IOException {
        if (!rowChecksEnabled()) {
            return null;
        }
        RowValidation.Outcome outcome = checked(read(new File(path)));
        if (!outcome.kept().isEmpty() || outcome.rejected().isEmpty()) {
            return null;
        }
        StringBuilder why = new StringBuilder("Every row failed the checks:");
        outcome.rejected().stream().limit(5).forEach(r -> why.append(' ').append(r.instructionID()).append(' ').append(r.reasonCode())
                .append(" (").append(r.failureReason()).append(");"));
        if (outcome.rejected().size() > 5) {
            why.append(" and ").append(outcome.rejected().size() - 5).append(" more");
        }
        return why.toString();
    }

    private RowValidation.Outcome checked(List<Transaction> rows) {
        return RowValidation.check(rows, mode -> paymentModes.getByMode(mode) != null, rowValidation.payeeIdentifierTypes());
    }

    private List<Transaction> read(File file) throws IOException {
        try (Reader reader = new FileReader(file, UTF_8)) {
            return BatchFiles.parse(csvMapper, reader);
        }
    }

    /** Gives every row the programme's account as its payer. Null, with the rows as they were, when there is none. */
    Payer updateIncomingData(Headers request, List<Transaction> rows) {
        String registeringInstituteId = text(request, HEADER_REGISTERING_INSTITUTE_ID);
        String programId = text(request, HEADER_PROGRAM_ID);
        // a crediting batch handed to this bank (PHEE-486): it pays from the programme's account at this bank, named
        // by the institution the hand-off carries
        boolean handedOff = StringUtils.hasText(text(request, HEADER_PROGRAM_BATCH_ID));
        if (handedOff) {
            registeringInstituteId = text(request, HEADER_PROGRAM_INSTITUTION_ID);
        }
        if (!(StringUtils.hasText(registeringInstituteId) && StringUtils.hasText(programId))) {
            return null;
        }
        RegisteringInstitutionConfig institution = budgetAccounts.getByRegisteringInstituteId(registeringInstituteId);
        Program program = institution == null ? null : institution.getByProgramId(programId);
        if (program == null) {
            return null;
        }
        Program.Account account = handedOff ? program.accountAt(text(request, HEADER_PLATFORM_TENANT_ID), registeringInstituteId)
                : new Program.Account(program.getIdentifierType(), program.getIdentifierValue());
        if (account == null) {
            // each row then keeps its payer and is refused where it posts (the payer isn't this bank's customer)
            log.warn("Programme {} of {} has no account at {} (budget-account banks): the handed-off batch keeps its payers",
                    program.getId(), institution.getId(), text(request, HEADER_PLATFORM_TENANT_ID));
            return null;
        }
        rows.forEach(row -> {
            row.setPayerIdentifierType(account.getIdentifierType());
            row.setPayerIdentifier(account.getIdentifierValue());
        });
        return new Payer(program.getName(), account.getIdentifierType(), account.getIdentifierValue());
    }

    private Map<String, Object> variables(Headers request, List<Transaction> rows, Payer payer) {
        String purpose = text(request, PURPOSE);
        List<Integer> phases = phaseUtils.getValues();

        Map<String, Object> variables = new HashMap<>();
        variables.put(FILE_NAME, text(request, FILE_NAME));
        variables.put(REQUEST_ID, text(request, HEADER_CLIENT_CORRELATION_ID));
        variables.put(CLIENT_CORRELATION_ID, text(request, HEADER_CLIENT_CORRELATION_ID));
        variables.put(PURPOSE, purpose == null || purpose.isEmpty() ? "test payment" : purpose);
        variables.put(TENANT_ID, text(request, HEADER_PLATFORM_TENANT_ID));
        variables.put(CALLBACK, text(request, CALLBACK));
        variables.put(PHASES, phases);
        variables.put(PHASE_COUNT, phases.size());
        variables.put(PROGRAM_NAME, payer == null ? null : payer.programName());
        variables.put(PAYER_IDENTIFIER_TYPE, payer == null ? null : payer.identifierType());
        variables.put(PAYER_IDENTIFIER_VALUE, payer == null ? null : payer.identifier());
        // the batch's payer and currency, which the payer's bank authorizes against (PHEE-493): a programme's account
        // when one is set above, else the rows' one payer; left unset when the rows name more than one
        BatchPayer batchPayer = BatchPayer.of(rows);
        if (payer == null && batchPayer.identifier() != null) {
            variables.put(PAYER_IDENTIFIER_TYPE, batchPayer.identifierType());
            variables.put(PAYER_IDENTIFIER_VALUE, batchPayer.identifier());
        }
        if (batchPayer.currency() != null) {
            variables.put(CURRENCY, batchPayer.currency());
        }
        variables.put(REGISTERING_INSTITUTE_ID, text(request, HEADER_REGISTERING_INSTITUTE_ID));
        variables.put(IS_FILE_VALID, true);
        variables.put(PAYEE_DFSP_ID, null);
        // set on a crediting batch handed to this tenant to pay, which init-sub-batch then pays here (PHEE-486)
        variables.put(PROGRAM_BATCH_ID, text(request, HEADER_PROGRAM_BATCH_ID));
        // forwarded with a CLOSEDLOOP hand-off, so the paying bank pays from this programme's account there (PHEE-486)
        variables.put(PROGRAM_ID, text(request, HEADER_PROGRAM_ID));

        variables.put(BATCH_AGGREGATE_ENABLED, workers.isBatchAggregateEnabled);
        variables.put(PARTY_LOOKUP_ENABLED, workers.isPartyLookUpWorkerEnabled);
        variables.put(AUTHORIZATION_ENABLED, workers.isAuthorizationWorkerEnabled);
        variables.put(APPROVAL_ENABLED, workers.isApprovalWorkerEnabled);
        variables.put(DE_DUPLICATION_ENABLE, workers.isTransactionDeduplicationEnabled);
        variables.put(ORDERING_ENABLED, workers.isOrderingWorkerEnabled);
        variables.put(SPLITTING_ENABLED, workers.isSplittingWorkerEnabled);
        variables.put(FORMATTING_ENABLED, workers.isFormattingWorkerEnabled);
        variables.put(COMPLETION_THRESHOLD_CHECK_ENABLED, workers.isCompletionThresholdCheckEnabled);
        variables.put(MERGE_ENABLED, workers.isMergeBackWorkerEnabled);
        variables.put(MAX_STATUS_RETRY, batchFlow.completionThresholdCheck().maxRetry());
        variables.put(COMPLETION_THRESHOLD, batchFlow.completionThresholdCheck().completionThreshold());
        variables.put(THRESHOLD_DELAY, Utils.getZeebeTimerValue(batchFlow.completionThresholdCheck().delay()));
        variables.put(BULK_NOTIF_SUCCESS, false);
        variables.put(BULK_NOTIF_FAILURE, false);
        variables.put(MAX_CALLBACK_RETRY, callback.maxRetry());
        return variables;
    }

    /** Null when the workflow started, else the 500 that says it didn't. */
    CamelApiResponse startWorkflow(Headers request, String batchId, Map<String, Object> variables) {
        String tenant = text(request, HEADER_PLATFORM_TENANT_ID);
        // GovStack mode, where an institution is named, has its own workflow
        String flow = StringUtils.hasText(text(request, HEADER_REGISTERING_INSTITUTE_ID)) ? "batch-transactions-govstack"
                : "batch-transactions";
        String workflowId = Utils.getTenantSpecificWorkflowId(workflowFor(tenant, flow), tenant);
        log.info("Batch {}: starting the workflow {}", batchId, workflowId);
        try {
            zeebe.startZeebeWorkflow(workflowId, "", variables);
            return null;
        } catch (ClientStatusException e) {
            log.error("Zeebe did not start the workflow {} of batch {}: {}", workflowId, batchId, e.getStatusCode());
            throw e;
        } catch (Exception e) {
            log.error("Zeebe did not start the workflow {} of batch {}: {}", workflowId, batchId, e.getClass().getSimpleName());
            JSONObject error = new JSONObject();
            error.put("errorCode", 500);
            error.put("errorDescription", "Unable to start zeebe workflow");
            error.put("developerMessage", e.getLocalizedMessage());
            return new CamelApiResponse(error.toString(), 500);
        }
    }

    private String workflowFor(String tenantId, String useCase) {
        for (TenantImplementation tenant : tenantFlows.getTenants()) {
            if (tenant.getId().equals(tenantId)) {
                return tenant.getFlows().getOrDefault(useCase, "default");
            }
        }
        return "default";
    }

    /** The polling path of a started batch; a batch that didn't start keeps its error (PHEE-552). */
    CamelApiResponse pollingOutput(String batchId, CamelApiResponse notStarted) {
        if (notStarted != null) {
            return notStarted;
        }
        JSONObject json = new JSONObject();
        json.put("PollingPath", pollingApi.path() + batchId);
        json.put("SuggestedCallbackSeconds", pollingApi.timer());
        return new CamelApiResponse(json.toString(), 202);
    }

    private static String text(Headers request, String name) {
        return (String) request.get(name);
    }
}
