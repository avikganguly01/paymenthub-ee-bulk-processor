package org.mifos.processor.bulk.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * {@code security-server.*}: the GovStack security server (pub-sub) (PHEE-547: these were {@code @Value} injections).
 */
@Validated
@ConfigurationProperties(prefix = "security-server")
public record SecurityServerProperties(@DefaultValue("") String host, @DefaultValue("") String baseuri, @DefaultValue("") String country,
        @DefaultValue("") String organisation, @DefaultValue Endpoints endpoints) {

    public record Endpoints(@DefaultValue("") String subs) {
    }
}
