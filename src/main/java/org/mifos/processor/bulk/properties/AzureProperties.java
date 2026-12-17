package org.mifos.processor.bulk.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * {@code cloud.azure.blob.*}: Azure Blob storage (off unless cloud.azure.enabled) (PHEE-547: these were {@code @Value}
 * injections).
 */
@Validated
@ConfigurationProperties(prefix = "cloud.azure.blob")
public record AzureProperties(@DefaultValue("") String connectionString) {
}
