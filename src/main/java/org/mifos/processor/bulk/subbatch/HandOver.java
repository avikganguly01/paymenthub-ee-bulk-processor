package org.mifos.processor.bulk.subbatch;

import static org.mifos.processor.bulk.camel.config.CamelProperties.PROGRAM_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.DEBULKINGDFSPID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYEE_DFSP_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYMENT_MODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.extern.slf4j.Slf4j;
import org.mifos.processor.bulk.closedloop.BankAccounts;
import org.mifos.processor.bulk.closedloop.ClosedLoopBanks;
import org.mifos.processor.bulk.closedloop.HandOffChecks;
import org.mifos.processor.bulk.config.BudgetAccountConfig;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.config.RegisteringInstitutionConfig;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.SubBatchEntity;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Tenants;
import org.mifos.processor.bulk.utility.Utils;
import org.mifos.processor.bulk.zeebe.ZeebeProcessStarter;
import org.springframework.stereotype.Component;

/** Hands a sub-batch of a BULK payment mode to the workflow that pays it. */
@Slf4j
@Component
public class HandOver {

    /**
     * BULK modes a paying bank pays itself when the batch is handed to it: only these. Another BULK mode with
     * {@code X-Program-Batch-ID} is handled as its configuration says (PHEE-486).
     */
    private static final Set<String> ON_US_ONLY_MODES = Set.of("CLOSEDLOOP");

    /** Splitting names a sub-batch file after the payees' bank when the batch was split by it. */
    private static final Pattern PAYEE_BANK = Pattern.compile(".*_sub-batch-([\\w-]+)\\.csv");

    private final BatchFiles files;
    private final ZeebeProcessStarter workflows;
    private final Tenants tenants;
    private final ClosedLoopBanks closedLoopBanks;
    private final BankAccounts bankAccounts;
    private final BudgetAccountConfig budgetAccounts;
    private final ObjectMapper json;
    private final boolean partyLookupEnabled;

    public HandOver(BatchFiles files, ZeebeProcessStarter workflows, Tenants tenants, ClosedLoopBanks closedLoopBanks,
            BankAccounts bankAccounts, BudgetAccountConfig budgetAccounts, ObjectMapper json, BatchFlowProperties config) {
        this.files = files;
        this.workflows = workflows;
        this.tenants = tenants;
        this.closedLoopBanks = closedLoopBanks;
        this.bankAccounts = bankAccounts;
        this.budgetAccounts = budgetAccounts;
        this.json = json;
        this.partyLookupEnabled = config.partylookup().enable();
    }

    /**
     * Never throws, so that Zeebe doesn't run the step again: a start without an answer may have started the workflow,
     * and a second one would pay the sub-batch again.
     *
     * @return false if anything failed
     */
    boolean start(Map<String, Object> variables, Map<String, Object> learned, List<Transaction> rows, PaymentModeMapping mode,
            SubBatchEntity subBatch) {
        String file = (String) learned.get(FILE_NAME);
        try {
            String paymentMode = rows.get(0).getPaymentMode();
            String tenant = (String) variables.get(TENANT_ID);
            learned.put(PAYMENT_MODE, paymentMode);
            String payeeBank = payeeBank(variables, file);
            if (payeeBank != null) {
                learned.put(PAYEE_DFSP_ID, payeeBank);
            }
            String handOffTo = handOffTenant(payeeBank, mode.getDebulkingDfspid(), tenant, tenants);
            if (payeeBank != null && !payeeBank.equals(handOffTo)) {
                log.warn("Payee bank {} is not a tenant of this Payment Hub: its crediting batch goes to {}, which refuses each row",
                        payeeBank, handOffTo);
            }
            learned.put(DEBULKINGDFSPID, handOffTo);
            String handOffFile = file;
            if (isOnUsOnly(paymentMode) && closedLoopBanks.isChecksEnabled()) {
                handOffFile = checkBeforeHandOff(variables, learned, rows, handOffTo, subBatch);
                if (handOffFile == null) {
                    return true; // every row rejected and recorded
                }
            }
            Map<String, Object> all = new HashMap<>(variables);
            // the variables are the job's, kept from sub-batch to sub-batch: a name that doesn't give the payee bank
            // mustn't leave the previous sub-batch's, which handed the rows to the wrong bank (PHEE-486)
            all.remove(PAYEE_DFSP_ID);
            all.putAll(learned);
            workflows.startZeebeWorkflow(Utils.getBulkConnectorBpmnName(mode.getEndpoint(), mode.getId(), tenant),
                    handOffVariables(all, handOffFile));
            return true;
        } catch (Throwable e) {
            // an exception's text can name a customer
            log.error("Sub-batch {} counts as failed, its hand-over isn't tried again: {}", file,
                    e instanceof ClientStatusException refusal ? refusal.getStatusCode() : e.getClass().getSimpleName());
            log.debug("Hand-over of {} failed", file, e);
            return false;
        }
    }

    /**
     * Only files split by party lookup are named {@code <uuid>_sub-batch-<payeeDfspId>.csv}; count-split files are
     * {@code <uuid>_sub-batch-<n>.csv}, which would give "1", "2", ... as the payee's bank.
     */
    private String payeeBank(Map<String, Object> variables, String file) {
        if (!partyLookupEnabled || Boolean.TRUE.equals(variables.get(PARTY_LOOKUP_FAILED))
                || !Boolean.TRUE.equals(variables.get("batchAccountLookup"))) {
            return null;
        }
        Matcher name = PAYEE_BANK.matcher(file);
        if (!name.matches()) {
            log.warn("Sub-batch file {} doesn't name its payee bank", file);
            return null;
        }
        return name.group(1);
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
    private String checkBeforeHandOff(Map<String, Object> variables, Map<String, Object> learned, List<Transaction> rows, String bank,
            SubBatchEntity subBatch) {
        String file = (String) learned.get(FILE_NAME);
        String institution = text(variables.get(REGISTERING_INSTITUTE_ID));
        Program programme = programmeOf(institution, text(variables.get(PROGRAM_ID)));
        Program.Account account = programme == null ? null : programme.accountAt(bank, institution);
        HandOffChecks.Result result = HandOffChecks.check(rows, bank, programme, account, bankAccounts);
        if (result.rejected().isEmpty()) {
            return file;
        }
        // filed under their sub-batch: under the batch they were counted twice, once there and once in the sub-batch's
        // figures, which keep the rows it was split with when it's never handed off
        List<RejectedPayee> rejected = subBatch == null || subBatch.getSubBatchId() == null ? result.rejected()
                : result.rejected().stream().map(r -> r.inSubBatch(subBatch.getSubBatchId())).toList();
        learned.put(REJECTED_PAYEES, withRejected(variables.get(REJECTED_PAYEES), rejected, json));
        log.info("CLOSEDLOOP sub-batch {} for {}: {} of {} rows rejected before the hand-off", file, bank, rejected.size(), rows.size());
        if (result.payable().isEmpty()) {
            return null;
        }
        String checkedFile = checkedFileName(file);
        files.saveRows(checkedFile, result.payable());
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
        Map<String, Object> handOff = new HashMap<>(variables);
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
        RegisteringInstitutionConfig config = budgetAccounts.getByRegisteringInstituteId(institution);
        return config == null ? null : config.getByProgramId(programId);
    }

    /**
     * The batch's rejected payees with these added, one per row: a row already listed is replaced by its new rejection.
     * The earlier ones as the account lookup recorded them.
     */
    public static List<RejectedPayee> withRejected(Object earlier, List<RejectedPayee> added, ObjectMapper objectMapper) {
        Map<String, RejectedPayee> byRow = new LinkedHashMap<>();
        if (earlier != null) {
            objectMapper.convertValue(earlier, new TypeReference<List<RejectedPayee>>() {}).forEach(r -> byRow.put(r.instructionID(), r));
        }
        added.forEach(r -> byRow.put(r.instructionID(), r));
        return new ArrayList<>(byRow.values());
    }

    private static String text(Object value) {
        return value == null || value.toString().isBlank() ? null : value.toString();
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
}
