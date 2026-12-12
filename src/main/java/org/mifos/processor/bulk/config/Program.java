package org.mifos.processor.bulk.config;

import java.util.HashMap;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * A programme under {@code budget-account.registering-institutions[].programs[]}. Its identifier is the programme
 * account at the registering institution's own bank; {@code banks} names its programme account at each other contracted
 * bank, from which that bank pays the programme's CLOSEDLOOP rows on-us (PHEE-486).
 */
@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
public class Program {

    private String id;
    private String name;
    private String identifierType;
    private String identifierValue;
    /** The programme account at each contracted bank, by the bank's tenant (PHEE-486). */
    private Map<String, Account> banks = new HashMap<>();

    /** A programme account: how the paying bank finds it. */
    @Getter
    @Setter
    @AllArgsConstructor
    @NoArgsConstructor
    public static class Account {

        private String identifierType;
        private String identifierValue;
    }

    /**
     * The programme account a bank pays from: the one {@code banks} names for it, else the programme's own identifier
     * when the bank is the registering institution's, else null (the programme has no account there).
     */
    public Account accountAt(String bank, String registeringInstitutionId) {
        if (bank == null) {
            return null;
        }
        Account account = banks == null ? null : banks.get(bank);
        if (account != null) {
            return account;
        }
        return bank.equals(registeringInstitutionId) ? new Account(identifierType, identifierValue) : null;
    }
}
