package org.mifos.processor.bulk.validation;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.closedloop.AccountCheck;
import org.mifos.processor.bulk.closedloop.BankAccounts;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Tenants;

/** PHEE-491: Prepayment_Validation reports what paying the batch would refuse, without paying. */
class PrepaymentValidationTest {

    private static final Tenants TENANTS = new Tenants("greenbank,bluebank,redbank");

    /** redbank: 0423810478 can receive, 0423810479 has no account; the programme account holds 100 USD. */
    private static final class Accounts implements BankAccounts {

        final List<String> asked = new CopyOnWriteArrayList<>();

        @Override
        public AccountCheck status(String bank, String type, String id) {
            asked.add(bank + ":" + id);
            return "0423810478".equals(id) ? AccountCheck.of("savingsAccountStatusType.active", "") : AccountCheck.NOT_FOUND;
        }

        @Override
        public Optional<Balance> availableBalance(String bank, String type, String id) {
            return Optional.of(new Balance(new BigDecimal("100"), "USD"));
        }
    }

    private static Transaction row(String id, String mode, String payee, String amount) {
        Transaction row = new Transaction();
        row.setRequestId(id);
        row.setPaymentMode(mode);
        row.setPayeeIdentifierType("MSISDN");
        row.setPayeeIdentifier(payee);
        row.setAmount(amount);
        row.setCurrency("USD");
        return row;
    }

    private static PrepaymentValidation.Setup setup(String institution, Program programme, PayeeDirectory directory,
            BankAccounts accounts) {
        return new PrepaymentValidation.Setup("greenbank", institution, programme,
                mode -> mode.equals("CLOSEDLOOP") || mode.equals("MOJALOOP"), Map.of(),
                mode -> "CLOSEDLOOP".equals(mode) ? "redbank" : null, TENANTS, directory, accounts, true);
    }

    private static List<String> reasons(PrepaymentValidation.Result result) {
        return result.failedInstructions().stream().map(f -> f.instructionID() + " " + f.reasonCode()).toList();
    }

    @Test
    void aClosedLoopBatch_eachPayeeIsCheckedAtThePayingBank_andMojaloopPayeesAreCountedUnchecked() {
        Accounts accounts = new Accounts();
        PrepaymentValidation.Result result = PrepaymentValidation.validate("c-1",
                List.of(row("r1", "CLOSEDLOOP", "0423810478", "10"), row("r2", "CLOSEDLOOP", "0423810479", "10"),
                        row("r3", "MOJALOOP", "0495822412", "10"), row("r4", "NOSUCHMODE", "0495822412", "10"),
                        row("r5", "CLOSEDLOOP", "0423810478", "-1")),
                setup(null, null, null, accounts));

        assertThat(reasons(result)).containsExactlyInAnyOrder("r2 AC01", "r4 AG03", "r5 AM12");
        assertThat(result.numberOfInstructions()).isEqualTo(5);
        assertThat(result.numberOfFailedCases()).isEqualTo(3);
        assertThat(result.numberOfUncheckedCases()).isEqualTo(1); // r3: the switch checks it when it's paid
        assertThat(accounts.asked).containsExactlyInAnyOrder("redbank:0423810478", "redbank:0423810479");
    }

    @Test
    void aGovStackBatch_anUnregisteredPayeeFails_andARegisteredOneIsCheckedAtItsOwnBank() {
        Accounts accounts = new Accounts();
        PayeeDirectory directory = (institution, payee) -> switch (payee) {
            case "0423810478" -> new PayeeDirectory.Entry(PayeeDirectory.Entry.Outcome.FOUND, "bluebank", "000000001");
            case "0000000000" -> PayeeDirectory.Entry.UNAVAILABLE;
            default -> PayeeDirectory.Entry.NOT_REGISTERED;
        };
        PrepaymentValidation.Result result = PrepaymentValidation.validate("c-2", List.of(row("r1", "CLOSEDLOOP", "0423810478", "10"),
                row("r2", "CLOSEDLOOP", "0999999999", "10"), row("r3", "CLOSEDLOOP", "0000000000", "10")),
                setup("greenbank", null, directory, accounts));

        assertThat(result.failedInstructions()).extracting(RejectedPayee::instructionID, RejectedPayee::reasonCode)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("r2", "AC03"));
        assertThat(result.numberOfUncheckedCases()).isEqualTo(1); // r3: account-mapper couldn't be asked
        assertThat(accounts.asked).containsExactly("bluebank:0423810478"); // its own bank, not the mode's redbank
    }

    @Test
    void aProgrammeBatch_whoseTotalExceedsTheProgrammeAccountAtThePayingBank_failsEveryRowThere() {
        Program programme = new Program("SocialWelfare", "Social Welfare", "MSISDN", "0413509790",
                Map.of("redbank", new Program.Account("MSISDN", "0423509790")));
        PrepaymentValidation.Result result = PrepaymentValidation.validate("c-3",
                List.of(row("r1", "CLOSEDLOOP", "0423810478", "60"), row("r2", "CLOSEDLOOP", "0423810478", "60")), setup("greenbank",
                        programme, (i, p) -> new PayeeDirectory.Entry(PayeeDirectory.Entry.Outcome.FOUND, "redbank", "1"), new Accounts()));

        assertThat(reasons(result)).containsExactly("r1 AM04", "r2 AM04");
        assertThat(result.failedInstructions().get(0).failureReason()).contains("Insufficient funds in the programme account at redbank");
    }
}
