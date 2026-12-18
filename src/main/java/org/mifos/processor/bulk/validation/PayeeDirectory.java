package org.mifos.processor.bulk.validation;

/**
 * Where a GovStack batch's payees are registered: account-mapper, for the registering institution (PHEE-491).
 */
public interface PayeeDirectory {

    /** A payee's entry: found at a bank, not registered, or not known because the directory couldn't be asked. */
    record Entry(Outcome outcome, String bank, String financialAddress) {

        public enum Outcome {
            FOUND, NOT_REGISTERED, UNAVAILABLE
        }

        static final Entry NOT_REGISTERED = new Entry(Outcome.NOT_REGISTERED, null, null);
        static final Entry UNAVAILABLE = new Entry(Outcome.UNAVAILABLE, null, null);
    }

    Entry find(String registeringInstitutionId, String payeeFunctionalId);
}
