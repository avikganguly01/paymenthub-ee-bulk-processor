package org.mifos.processor.bulk.properties;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * {@code pollingApi.*: the batch summary path given to the client, and its polling interval} (PHEE-547: these were
 * {@code @Value} injections).
 */
@Validated
@ConfigurationProperties(prefix = "pollingapi")
public record PollingApiProperties(@NotBlank String path, @NotBlank String timer) {
}
