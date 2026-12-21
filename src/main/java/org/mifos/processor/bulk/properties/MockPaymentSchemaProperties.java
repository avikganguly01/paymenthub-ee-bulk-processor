package org.mifos.processor.bulk.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * {@code mock-payment-schema.*}: the old names of the batch authorizer's settings, read only as deprecated fallbacks
 * for {@code batch-authorization.contactpoint} and {@code batch-authorization.endpoint} (PHEE-411). No defaults, so an
 * unset name can be told from a set one. Remove after one release.
 */
@Validated
@ConfigurationProperties(prefix = "mock-payment-schema")
public record MockPaymentSchemaProperties(@DefaultValue("") String contactpoint, @DefaultValue Endpoints endpoints) {

    public record Endpoints(@DefaultValue("") String authorization) {
    }
}
