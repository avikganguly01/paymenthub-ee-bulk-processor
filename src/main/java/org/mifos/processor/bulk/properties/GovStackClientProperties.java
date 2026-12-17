package org.mifos.processor.bulk.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * {@code gov-stack-client.*}: the header GovStack pub-sub calls carry (PHEE-547: these were {@code @Value} injections).
 */
@Validated
@ConfigurationProperties(prefix = "gov-stack-client")
public record GovStackClientProperties(@DefaultValue("X-GovStack-Client") String headerKey, @DefaultValue("") String headerValue) {
}
