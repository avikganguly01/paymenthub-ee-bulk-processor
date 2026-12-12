package org.mifos.processor.bulk.closedloop;

import java.util.Locale;

/**
 * What a bank said about an account (PHEE-486). {@code UNAVAILABLE}: the bank's account service didn't answer, so
 * nothing is known about the account.
 *
 * @param outcome
 *            what the account is
 * @param status
 *            the bank's own status code, for the reason given to the source; null when none
 */
public record AccountCheck(Outcome outcome, String status) {

    public enum Outcome {
        CAN_RECEIVE, NOT_FOUND, CLOSED, NOT_ACTIVE, BLOCKED, UNAVAILABLE
    }

    public static final AccountCheck NOT_FOUND = new AccountCheck(Outcome.NOT_FOUND, null);
    public static final AccountCheck UNAVAILABLE = new AccountCheck(Outcome.UNAVAILABLE, null);

    /**
     * The account from Fineract's interop status and sub-status codes, such as {@code savingsAccountStatusType.active}
     * and {@code SavingsAccountSubStatusEnum.blockCredit}. Only an active account that isn't blocked for credits can
     * receive the payment.
     */
    public static AccountCheck of(String accountStatus, String subStatus) {
        String status = accountStatus == null ? "" : accountStatus.toLowerCase(Locale.ROOT);
        String sub = subStatus == null ? "" : subStatus.toLowerCase(Locale.ROOT);
        if (status.endsWith(".closed")) {
            return new AccountCheck(Outcome.CLOSED, accountStatus);
        }
        if (!status.endsWith(".active")) {
            return new AccountCheck(Outcome.NOT_ACTIVE, accountStatus);
        }
        if (sub.endsWith(".block") || sub.endsWith(".blockcredit")) {
            return new AccountCheck(Outcome.BLOCKED, subStatus);
        }
        return new AccountCheck(Outcome.CAN_RECEIVE, accountStatus);
    }
}
