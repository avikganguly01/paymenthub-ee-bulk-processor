package org.mifos.processor.bulk.properties;

import java.util.List;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * {@code config.row-validation.*}: the checks every row of a batch file passes at intake (PHEE-490).
 *
 * @param enabled
 *            whether rows are checked; a row that fails is left out of the batch and reported, and the rest go on
 * @param payeeIdentifierTypes
 *            the payee identifier types each payment mode accepts, by mode; a mode not listed accepts any type
 */
@ConfigurationProperties(prefix = "config.row-validation")
public record RowValidationProperties(@DefaultValue("true") boolean enabled, Map<String, List<String>> payeeIdentifierTypes) {

    public RowValidationProperties {
        payeeIdentifierTypes = payeeIdentifierTypes == null ? Map.of() : Map.copyOf(payeeIdentifierTypes);
    }
}
