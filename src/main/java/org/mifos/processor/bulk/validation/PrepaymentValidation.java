package org.mifos.processor.bulk.validation;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;
import org.mifos.processor.bulk.camel.routes.InitSubBatchRoute;
import org.mifos.processor.bulk.closedloop.BankAccounts;
import org.mifos.processor.bulk.closedloop.HandOffChecks;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.RowValidation;
import org.mifos.processor.bulk.utility.Tenants;

/**
 * GovStack's Prepayment_Validation (Payments BB §9.1.2, PHEE-491): which of a batch's payment instructions would fail,
 * checked the way paying the batch would check them, without paying anything.
 * <ol>
 * <li>The intake's row checks (PHEE-490): missing fields, currency, amount, payment mode, payee identifier type.</li>
 * <li>For a GovStack batch (a registering institution), each payee in account-mapper: not registered fails with
 * {@code AC03}, as the account lookup reports it (§9.1.2 step 2).</li>
 * <li>For a CLOSEDLOOP row, the payee's account at the bank that would pay it, and a programme's funds there: the
 * checks made before a CLOSEDLOOP hand-off (PHEE-486; §9.1.2 step 3, Bulk_ValidateAccount).</li>
 * </ol>
 * A row that passes but whose account wasn't checked is counted as unchecked, not as valid: a MOJALOOP payee is checked
 * by the switch's party lookup when it is paid, and a payee whose directory or bank couldn't be asked is checked when
 * it posts.
 */
public final class PrepaymentValidation {

    /**
     * The answer: Prepayment_Validation_Response(Batch_ID, failed instructions). The failures have the shape the batch
     * callback already uses for rejected payees ({@code BulkValidateAccountResponse.yml}: instructionID, failureReason,
     * plus an ISO 20022 status and reason code).
     */
    public record Result(String clientCorrelationId, int numberOfInstructions, int numberOfFailedCases, int numberOfUncheckedCases,
            List<RejectedPayee> failedInstructions) {
    }

    /** What the checks need from this Payment Hub's configuration and the services they ask. */
    public record Setup(String tenant, String registeringInstitutionId, Program programme, Predicate<String> knownMode,
            Map<String, List<String>> payeeIdentifierTypes, Function<String, String> debulkingDfspidOfMode, Tenants tenants,
            PayeeDirectory directory, BankAccounts accounts, boolean bankChecks) {
    }

    private PrepaymentValidation() {}

    public static Result validate(String clientCorrelationId, List<Transaction> rows, Setup setup) {
        List<RejectedPayee> failed = new ArrayList<>();
        int unchecked = 0;

        RowValidation.Outcome rowChecks = RowValidation.check(rows, setup.knownMode(), setup.payeeIdentifierTypes());
        failed.addAll(rowChecks.rejected());

        boolean govStack = setup.registeringInstitutionId() != null && !setup.registeringInstitutionId().isBlank();
        Map<String, List<Transaction>> closedLoopByBank = new LinkedHashMap<>();
        for (Transaction row : rowChecks.kept()) {
            if (govStack) {
                PayeeDirectory.Entry entry = setup.directory().find(setup.registeringInstitutionId(), row.getPayeeIdentifier());
                if (entry.outcome() == PayeeDirectory.Entry.Outcome.NOT_REGISTERED) {
                    failed.add(RejectedPayee.notRegistered(row));
                    continue;
                }
                if (entry.outcome() == PayeeDirectory.Entry.Outcome.UNAVAILABLE) {
                    unchecked++;
                    continue;
                }
                row.setPayeeDfspId(entry.bank());
            }
            if (setup.bankChecks() && InitSubBatchRoute.isOnUsOnly(row.getPaymentMode())) {
                // the bank the CLOSEDLOOP hand-off would go to: the payee's bank for a GovStack batch, else the mode's
                // configured bank, else this one
                String bank = InitSubBatchRoute.handOffTenant(govStack ? row.getPayeeDfspId() : null,
                        setup.debulkingDfspidOfMode().apply(row.getPaymentMode()), setup.tenant(), setup.tenants());
                closedLoopByBank.computeIfAbsent(bank, b -> new ArrayList<>()).add(row);
            } else {
                unchecked++;
            }
        }

        for (Map.Entry<String, List<Transaction>> bankRows : closedLoopByBank.entrySet()) {
            String bank = bankRows.getKey();
            Program.Account account = setup.programme() == null ? null
                    : setup.programme().accountAt(bank, setup.registeringInstitutionId());
            failed.addAll(HandOffChecks.check(bankRows.getValue(), bank, setup.programme(), account, setup.accounts()).rejected());
        }
        return new Result(clientCorrelationId, rows.size(), failed.size(), unchecked, List.copyOf(failed));
    }
}
