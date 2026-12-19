package org.mifos.processor.bulk.properties;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * {@code channel.*}: connector-channel, which sub-batches are sent to (PHEE-547: these were {@code @Value} injections).
 */
@Validated
@ConfigurationProperties(prefix = "channel")
public record ChannelProperties(@NotBlank String hostname) {
}
