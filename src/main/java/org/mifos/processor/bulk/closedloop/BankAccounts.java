package org.mifos.processor.bulk.closedloop;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * Reads accounts at a contracted bank, through that bank's account service with the bank as tenant (PHEE-486): a
 * CLOSEDLOOP payee's account before the hand-off, and the programme's account there for the funds check.
 */
public interface BankAccounts {

    /** The account the identifier names at the bank. */
    AccountCheck status(String bank, String identifierType, String identifier);

    /** The account's available balance at the bank; empty when it can't be read. */
    Optional<Balance> availableBalance(String bank, String identifierType, String identifier);

    /** An available balance and its currency (null when the bank didn't say). */
    record Balance(BigDecimal amount, String currency) {
    }
}
