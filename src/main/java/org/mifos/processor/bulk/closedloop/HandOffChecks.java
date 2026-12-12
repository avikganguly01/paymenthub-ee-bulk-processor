package org.mifos.processor.bulk.closedloop;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Amounts;

/**
 * The checks the programme role makes before it hands a CLOSEDLOOP crediting batch to the bank that pays it (PHEE-486,
 * GovStack Payments BB 9.1.2 and 9.1.3 step 2). Each payee's account at that bank must exist, be active and accept
 * credits: a row that fails is rejected with its reason and left out, so the funds check covers only payable rows.
 * Then, for a programme's batch, the programme's account at the bank must hold the payable rows' total; if it doesn't,
 * or the programme has no account there, or its balance can't be read, the whole crediting batch is rejected. A row can
 * still fail when it posts (the account changed in between); it then comes back failed and nothing moves.
 */
public final class HandOffChecks {

    private HandOffChecks() {}

    /** Accounts checked at once: one at a time, a few thousand rows ran past the job's timeout. */
    static final int PARALLEL_CHECKS = 16;

    /**
     * How long all of a sub-batch's account checks may take; a row not checked by then goes ahead, and its posting
     * checks it. Under the init-sub-batch job's timeout.
     */
    static final Duration CHECK_DEADLINE = Duration.ofMinutes(3);

    /** The rows to hand off, and the ones rejected with their reasons. */
    public record Result(List<Transaction> payable, List<RejectedPayee> rejected) {
    }

    /**
     * @param programme
     *            the programme the batch pays for, or null for a batch that isn't a programme's (each row then pays
     *            from its own payer, and no funds check is made)
     * @param programmeAccount
     *            the programme's account at the bank; null when it has none there
     */
    public static Result check(List<Transaction> rows, String bank, Program programme, Program.Account programmeAccount,
            BankAccounts accounts) {
        List<Transaction> payable = new ArrayList<>();
        List<RejectedPayee> rejected = new ArrayList<>();
        if (programme != null && programmeAccount == null) {
            rows.forEach(row -> rejected.add(rejection(row, "AG01", "The programme " + programme.getId() + " has no account at " + bank)));
            return new Result(payable, rejected);
        }
        List<AccountCheck> checks = statuses(rows, bank, accounts, CHECK_DEADLINE);
        for (int i = 0; i < rows.size(); i++) {
            Transaction row = rows.get(i);
            AccountCheck check = checks.get(i);
            switch (check.outcome()) {
                case NOT_FOUND -> rejected.add(rejection(row, "AC01", "The payee has no account at " + bank));
                case CLOSED -> rejected.add(rejection(row, "AC04", "The payee's account at " + bank + " is closed"));
                case NOT_ACTIVE ->
                    rejected.add(rejection(row, "AC06", "The payee's account at " + bank + " isn't active (" + check.status() + ")"));
                case BLOCKED -> rejected.add(rejection(row, "AC06", "The payee's account at " + bank + " is blocked for credits"));
                case CAN_RECEIVE, UNAVAILABLE -> payable.add(row);
            }
        }
        if (programme == null || payable.isEmpty()) {
            return new Result(payable, rejected);
        }
        BigDecimal total = Amounts.sum(payable);
        Optional<BankAccounts.Balance> available = accounts.availableBalance(bank, programmeAccount.getIdentifierType(),
                programmeAccount.getIdentifierValue());
        String rowsCurrency = payable.get(0).getCurrency();
        String accountCurrency = available.map(BankAccounts.Balance::currency).orElse(null);
        if (accountCurrency != null && rowsCurrency != null && !accountCurrency.equalsIgnoreCase(rowsCurrency)) {
            String reason = "The programme account at " + bank + " is in " + accountCurrency + ", the payments in " + rowsCurrency;
            payable.forEach(row -> rejected.add(rejection(row, "AM03", reason)));
            return new Result(List.of(), rejected);
        }
        String shortfall = available.isEmpty() ? "The programme account's balance at " + bank + " couldn't be read"
                : available.get().amount().compareTo(total) < 0
                        ? "Insufficient funds in the programme account at " + bank + ": " + available.get().amount().toPlainString()
                                + " available, " + total.toPlainString() + " needed"
                        : null;
        if (shortfall != null) {
            payable.forEach(row -> rejected.add(rejection(row, "AM04", shortfall)));
            return new Result(List.of(), rejected);
        }
        return new Result(payable, rejected);
    }

    /**
     * Each row's payee account, checked {@link #PARALLEL_CHECKS} at a time; {@code UNAVAILABLE} for one not checked in
     * time.
     */
    static List<AccountCheck> statuses(List<Transaction> rows, String bank, BankAccounts accounts, Duration deadline) {
        long end = System.nanoTime() + deadline.toNanos();
        Semaphore permits = new Semaphore(PARALLEL_CHECKS);
        List<AccountCheck> checks = new ArrayList<>(rows.size());
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<AccountCheck>> futures = new ArrayList<>(rows.size());
            for (Transaction row : rows) {
                futures.add(executor.submit(() -> {
                    permits.acquire();
                    try {
                        return accounts.status(bank, row.getPayeeIdentifierType(), row.getPayeeIdentifier());
                    } finally {
                        permits.release();
                    }
                }));
            }
            for (Future<AccountCheck> future : futures) {
                checks.add(await(future, end));
            }
            futures.forEach(f -> f.cancel(true));
        }
        return checks;
    }

    private static AccountCheck await(Future<AccountCheck> future, long end) {
        try {
            return future.get(Math.max(end - System.nanoTime(), 0), TimeUnit.NANOSECONDS);
        } catch (TimeoutException | ExecutionException e) {
            return AccountCheck.UNAVAILABLE;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return AccountCheck.UNAVAILABLE;
        }
    }

    private static RejectedPayee rejection(Transaction row, String reasonCode, String reason) {
        return new RejectedPayee(row.getRequestId(), row.getPayeeIdentifier(), "RJCT", reasonCode, reason, row.getAmount(),
                row.getCurrency());
    }
}
