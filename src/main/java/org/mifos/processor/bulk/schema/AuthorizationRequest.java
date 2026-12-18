package org.mifos.processor.bulk.schema;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class AuthorizationRequest {

    private String batchId;

    private String payerIdentifier;

    private String currency;

    private String amount;

    /**
     * Not in GetAuthorizationRequest.yml: the type of {@code payerIdentifier} (MSISDN, ACCOUNT_ID...), so the payer's
     * bank (connector-ams-mifosx) knows how to resolve it (PHEE-493). Left out of the JSON when unset.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private String payerIdentifierType;
}
