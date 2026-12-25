package org.mifos.processor.bulk.closedloop;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;

/** PHEE-486 (design changes 6 and 13): payee accounts and programme funds are checked before a CLOSEDLOOP hand-off. */
class HandOffChecksTest {

    /** Accounts at one bank, by payee identifier, and the programme account's balance. */
    static class Bank implements BankAccounts {

        final Map<String, AccountCheck> accounts = new HashMap<>();
        Optional<BankAccounts.Balance> balance = Optional.of(new BankAccounts.Balance(new BigDecimal("1000"), "USD"));
        final List<String> calls = new CopyOnWriteArrayList<>();

        @Override
        public AccountCheck status(String bank, String identifierType, String identifier) {
            calls.add(bank + " status " + identifier);
            return accounts.getOrDefault(identifier,
                    AccountCheck.of("savingsAccountStatusType.active", "SavingsAccountSubStatusEnum.none"));
        }

        @Override
        public Optional<BankAccounts.Balance> availableBalance(String bank, String identifierType, String identifier) {
            calls.add(bank + " balance " + identifier);
            return balance;
        }
    }

    private final Bank bank = new Bank();
    private final Program programme = new Program("SocialWelfare", "Social Welfare", "MSISDN", "0413509790", new HashMap<>());
    private final Program.Account account = new Program.Account("MSISDN", "0423810475");

    private static Transaction row(String requestId, String payee, String amount) {
        Transaction transaction = new Transaction();
        transaction.setRequestId(requestId);
        transaction.setPayeeIdentifierType("MSISDN");
        transaction.setPayeeIdentifier(payee);
        transaction.setAmount(amount);
        transaction.setCurrency("USD");
        return transaction;
    }

    private static List<String> ids(List<?> rows) {
        return rows.stream().map(r -> r instanceof Transaction t ? t.getRequestId() : ((RejectedPayee) r).instructionID()).toList();
    }

    @Test
    void payableRowsWithFundsAreAllHandedOff() {
        HandOffChecks.Result result = HandOffChecks.check(List.of(row("r1", "p1", "10"), row("r2", "p2", "16")), "redbank", programme,
                account, bank);

        assertThat(ids(result.payable())).containsExactly("r1", "r2");
        assertThat(result.rejected()).isEmpty();
        assertThat(bank.calls).contains("redbank balance 0423810475");
    }

    @Test
    void aPayeeWithoutAnAccountOrWithAClosedOrBlockedOneIsRejectedWithItsReason() {
        bank.accounts.put("p2", AccountCheck.NOT_FOUND);
        bank.accounts.put("p3", AccountCheck.of("savingsAccountStatusType.closed", null));
        bank.accounts.put("p4", AccountCheck.of("savingsAccountStatusType.active", "SavingsAccountSubStatusEnum.blockCredit"));
        bank.accounts.put("p5", AccountCheck.of("savingsAccountStatusType.submitted.and.pending.approval", null));

        HandOffChecks.Result result = HandOffChecks.check(
                List.of(row("r1", "p1", "10"), row("r2", "p2", "1"), row("r3", "p3", "1"), row("r4", "p4", "1"), row("r5", "p5", "1")),
                "redbank", programme, account, bank);

        assertThat(ids(result.payable())).containsExactly("r1");
        assertThat(result.rejected()).extracting(RejectedPayee::reasonCode).containsExactly("AC01", "AC04", "AC06", "AC06");
        assertThat(result.rejected().get(0).failureReason()).isEqualTo("The payee has no account at redbank");
        assertThat(result.rejected().get(0).status()).isEqualTo("RJCT");
        assertThat(result.rejected().get(0).amount()).isEqualTo("1");
    }

    @Test
    void anAccountServiceThatDoesntAnswerLetsTheRowGoAhead_itsPostingChecksIt() {
        bank.accounts.put("p1", AccountCheck.UNAVAILABLE);

        HandOffChecks.Result result = HandOffChecks.check(List.of(row("r1", "p1", "10")), "redbank", programme, account, bank);

        assertThat(ids(result.payable())).containsExactly("r1");
    }

    @Test
    void tooLittleInTheProgrammeAccountRejectsTheWholeCreditingBatch_countingOnlyPayableRows() {
        bank.accounts.put("p3", AccountCheck.NOT_FOUND);
        bank.balance = Optional.of(new BankAccounts.Balance(new BigDecimal("25.99"), "USD"));

        HandOffChecks.Result enough = HandOffChecks.check(List.of(row("r1", "p1", "10"), row("r2", "p2", "15.99"), row("r3", "p3", "500")),
                "redbank", programme, account, bank);
        assertThat(ids(enough.payable())).containsExactly("r1", "r2");

        HandOffChecks.Result shortOf = HandOffChecks.check(List.of(row("r1", "p1", "10"), row("r2", "p2", "16")), "redbank", programme,
                account, bank);
        assertThat(shortOf.payable()).isEmpty();
        assertThat(shortOf.rejected()).extracting(RejectedPayee::reasonCode).containsExactly("AM04", "AM04");
        assertThat(shortOf.rejected().get(0).failureReason())
                .isEqualTo("Insufficient funds in the programme account at redbank: 25.99 available, 26 needed");
    }

    @Test
    void aBalanceThatCantBeReadRejectsTheCreditingBatch() {
        bank.balance = Optional.empty();

        HandOffChecks.Result result = HandOffChecks.check(List.of(row("r1", "p1", "10")), "redbank", programme, account, bank);

        assertThat(result.payable()).isEmpty();
        assertThat(result.rejected().get(0).failureReason()).isEqualTo("The programme account's balance at redbank couldn't be read");
    }

    @Test
    void aProgrammeWithNoAccountAtTheBankRejectsEveryRow_withoutAskingTheBank() {
        HandOffChecks.Result result = HandOffChecks.check(List.of(row("r1", "p1", "10")), "bluebank", programme, null, bank);

        assertThat(result.rejected()).extracting(RejectedPayee::reasonCode).containsExactly("AG01");
        assertThat(result.rejected().get(0).failureReason()).isEqualTo("The programme SocialWelfare has no account at bluebank");
        assertThat(bank.calls).isEmpty();
    }

    @Test
    void aBatchThatIsntAProgrammesHasItsAccountsCheckedButNoFunds() {
        HandOffChecks.Result result = HandOffChecks.check(List.of(row("r1", "p1", "10")), "redbank", null, null, bank);

        assertThat(ids(result.payable())).containsExactly("r1");
        assertThat(bank.calls).containsExactly("redbank status p1");
    }

    @Test
    void aRejectionFiledUnderItsSubBatchSaysSo_andOneThatIsntLeavesTheFieldOut() throws Exception {
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        RejectedPayee rejected = new RejectedPayee("r1", "p1", "RJCT", "AM04", "short", "10", "USD");

        assertThat(mapper.writeValueAsString(rejected)).doesNotContain("subBatchId");
        assertThat(mapper.writeValueAsString(rejected.inSubBatch("sub-1"))).contains("\"subBatchId\":\"sub-1\"");
        assertThat(org.mifos.processor.bulk.camel.routes.InitSubBatchRoute
                .withRejected(List.of(Map.of("instructionID", "r0", "reasonCode", "AC03")), List.of(rejected.inSubBatch("sub-1")), mapper))
                .extracting(RejectedPayee::instructionID, RejectedPayee::subBatchId)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("r0", null), org.assertj.core.groups.Tuple.tuple("r1", "sub-1"));
    }

    @Test
    void aProgrammeAccountInAnotherCurrencyRejectsTheCreditingBatch() {
        bank.balance = Optional.of(new BankAccounts.Balance(new BigDecimal("1000000"), "EUR"));

        HandOffChecks.Result result = HandOffChecks.check(List.of(row("r1", "p1", "10")), "redbank", programme, account, bank);

        assertThat(result.payable()).isEmpty();
        assertThat(result.rejected().get(0).reasonCode()).isEqualTo("AM03");
        assertThat(result.rejected().get(0).failureReason()).isEqualTo("The programme account at redbank is in EUR, the payments in USD");
    }

    @Test
    void anAccountCheckThatDoesntAnswerInTimeLetsTheRowGoAhead() {
        BankAccounts slow = new Bank() {

            @Override
            public AccountCheck status(String bank, String identifierType, String identifier) {
                try {
                    Thread.sleep(identifier.equals("slow") ? 5_000 : 0);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return AccountCheck.NOT_FOUND;
            }
        };

        List<AccountCheck> checks = HandOffChecks.statuses(List.of(row("r1", "fast", "1"), row("r2", "slow", "1")), "redbank", slow,
                java.time.Duration.ofMillis(500));

        assertThat(checks).extracting(AccountCheck::outcome).containsExactly(AccountCheck.Outcome.NOT_FOUND,
                AccountCheck.Outcome.UNAVAILABLE);
    }

    @Test
    void manyRowsAreCheckedAtOnce_inTheirOrder() {
        java.util.concurrent.atomic.AtomicInteger inFlight = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger most = new java.util.concurrent.atomic.AtomicInteger();
        BankAccounts counting = new Bank() {

            @Override
            public AccountCheck status(String bank, String identifierType, String identifier) {
                most.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                inFlight.decrementAndGet();
                return identifier.equals("p7") ? AccountCheck.NOT_FOUND : AccountCheck.of("savingsAccountStatusType.active", null);
            }
        };
        List<Transaction> rows = java.util.stream.IntStream.range(0, 64).mapToObj(i -> row("r" + i, "p" + i, "1")).toList();

        List<AccountCheck> checks = HandOffChecks.statuses(rows, "redbank", counting, java.time.Duration.ofSeconds(30));

        assertThat(checks.get(7).outcome()).isEqualTo(AccountCheck.Outcome.NOT_FOUND);
        assertThat(checks.get(8).outcome()).isEqualTo(AccountCheck.Outcome.CAN_RECEIVE);
        assertThat(most.get()).isGreaterThan(1).isLessThanOrEqualTo(HandOffChecks.PARALLEL_CHECKS);
    }

    @Test
    void aCheckedSubBatchIsHandedOffInAFileOfItsOwn_andTheHandOffDoesntCarryTheBatchsRejections() {
        assertThat(org.mifos.processor.bulk.camel.routes.InitSubBatchRoute.checkedFileName("abc_sub-batch-redbank.csv"))
                .isEqualTo("checked_abc_sub-batch-redbank.csv").matches(".*_sub-batch-redbank\\.csv");
        Map<String, Object> batch = new HashMap<>(
                Map.of("filename", "abc_sub-batch-redbank.csv", "rejectedPayees", List.of(), "batchId", "B1"));

        Map<String, Object> handOff = org.mifos.processor.bulk.camel.routes.InitSubBatchRoute.handOffVariables(batch,
                "checked_abc_sub-batch-redbank.csv");

        assertThat(handOff).containsEntry("filename", "checked_abc_sub-batch-redbank.csv").containsEntry("batchId", "B1")
                .doesNotContainKey("rejectedPayees");
        assertThat(batch).containsEntry("filename", "abc_sub-batch-redbank.csv").containsKey("rejectedPayees");
    }

    @Test
    void aRowRejectedAgainReplacesItsEarlierRejection() {
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        RejectedPayee again = new RejectedPayee("r1", "p1", "RJCT", "AM04", "short", "10", "USD");

        assertThat(org.mifos.processor.bulk.camel.routes.InitSubBatchRoute
                .withRejected(List.of(Map.of("instructionID", "r1", "reasonCode", "AM04")), List.of(again), mapper)).containsExactly(again);
    }

    @Test
    void onlyTheAccountServicesOwnNoAccountAnswerIsAMissingAccount() {
        AmsBankAccounts ams = new AmsBankAccounts(new org.springframework.boot.web.client.RestTemplateBuilder(), new ClosedLoopBanks(),
                new com.fasterxml.jackson.databind.ObjectMapper());

        assertThat(ams.isNoAccountAnswer("{\"errorDescription\":\"No account for MSISDN 0999\",\"errorCode\":404}")).isTrue();
        assertThat(ams.isNoAccountAnswer("<html>404 Not Found</html>")).isFalse();
        assertThat(ams.isNoAccountAnswer("{\"errorDescription\":\"Unknown tenant x\"}")).isFalse();
    }

    @Test
    void aBankElsewhereIsAskedAsItsTenantThere() {
        ClosedLoopBanks banks = new ClosedLoopBanks();
        ClosedLoopBanks.Bank blue = new ClosedLoopBanks.Bank();
        blue.setTenant("blue1");
        banks.getBanks().put("bluebank", blue);

        assertThat(banks.tenantOf("bluebank")).isEqualTo("blue1");
        assertThat(banks.tenantOf("redbank")).isEqualTo("redbank");
    }
}
