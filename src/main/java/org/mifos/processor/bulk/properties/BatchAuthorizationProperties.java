package org.mifos.processor.bulk.properties;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * {@code batch-authorization.*}: the payer bank's batch authorizer and where it calls back (PHEE-547: these were
 * {@code @Value} injections).
 *
 * @param callbackUrl
 *            where the authorizer sends its Y/N decision
 * @param contactpoint
 *            the authorizer's base URL. No default (PHEE-411): with authorization on and none set, the job raises an
 *            incident. The deprecated {@code mock-payment-schema.contactpoint} is read when this is blank
 *            ({@link BatchAuthorizerSettings}).
 * @param endpoint
 *            the path a batch's ID is appended to; blank means the deprecated
 *            {@code mock-payment-schema.endpoints.authorization}, else {@code /batches/}
 */
@Validated
@ConfigurationProperties(prefix = "batch-authorization")
public record BatchAuthorizationProperties(@NotBlank String callbackUrl, @DefaultValue("") String contactpoint,
        @DefaultValue("") String endpoint) {
}
