package org.mifos.processor.bulk.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * {@code callback.*: where a batch's X-CallbackURL may point, and how often a callback is retried} (PHEE-547: these
 * were {@code @Value} injections).
 */
@Validated
@ConfigurationProperties(prefix = "callback")
public record CallbackProperties(@DefaultValue("3") int maxRetry, @DefaultValue("") String allowedHosts,
        @DefaultValue("true") boolean blockLocalAddresses) {
}
