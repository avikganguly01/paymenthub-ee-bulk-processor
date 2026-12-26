package org.mifos.processor.bulk.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** {@code camel.disable-ssl}: the setting keeps the name that deployments already use. */
@ConfigurationProperties(prefix = "camel")
public record TlsProperties(@DefaultValue("false") boolean disableSsl) {
}
