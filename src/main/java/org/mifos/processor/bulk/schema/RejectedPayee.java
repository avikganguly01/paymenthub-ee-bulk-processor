package org.mifos.processor.bulk.schema;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * A payee the account lookup couldn't resolve, so it was left out of the payment (PHEE-542). The source is told about
 * each one in the batch callback, in the shape of the GovStack spec's failed account lookups
 * ({@code api/G2P API YAMLs/BulkValidateAccountResponse.yml}: {@code instructionID}, {@code failureReason}), with an
 * ISO 20022 status ({@code RJCT}) and reason code. The spec names no reason codes; {@code AC03} (invalid creditor
 * account) is Payment Hub's choice for a payee the mapper doesn't know.
 *
 * <p>
 * Deviation from the spec: its {@code instructionID} is at most 16 characters; Payment Hub's is the row's request ID, a
 * 36-character UUID, kept whole rather than truncated so it stays unique (as {@code clientCorrelationId} already
 * exceeds the spec's 12).
 *
 * @param instructionID
 *            the row's request ID
 * @param payeeFunctionalID
 *            the payee's identifier in the batch file
 * @param amount
 *            the row's amount, so the batch's figures can count the payee as failed (not in the spec's shape)
 * @param currency
 *            the row's currency
 * @param subBatchId
 *            the sub-batch the row was in, for a row rejected when its sub-batch was checked before a CLOSEDLOOP
 *            hand-off, so it's counted in that sub-batch's figures and not again in the batch's own (PHEE-486); left
 *            out otherwise (not in the spec's shape)
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record RejectedPayee(String instructionID, String payeeFunctionalID, String status, String reasonCode, String failureReason,
        String amount, String currency, @JsonInclude(JsonInclude.Include.NON_NULL) String subBatchId) {

    public RejectedPayee(String instructionID, String payeeFunctionalID, String status, String reasonCode, String failureReason,
            String amount, String currency) {
        this(instructionID, payeeFunctionalID, status, reasonCode, failureReason, amount, currency, null);
    }

    /** This rejection, of a row in the given sub-batch. */
    public RejectedPayee inSubBatch(String id) {
        return new RejectedPayee(instructionID, payeeFunctionalID, status, reasonCode, failureReason, amount, currency, id);
    }

    public static final String NOT_REGISTERED = "The payee is not registered in the account mapper";

    public static RejectedPayee notRegistered(Transaction transaction) {
        return new RejectedPayee(transaction.getRequestId(), transaction.getPayeeIdentifier(), "RJCT", "AC03", NOT_REGISTERED,
                transaction.getAmount(), transaction.getCurrency());
    }
}
