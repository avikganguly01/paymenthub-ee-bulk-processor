package org.mifos.processor.bulk.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/** {@code bpmn.flows.*}: the workflows bulk-processor starts (PHEE-547: these were {@code @Value} injections). */
@Validated
@ConfigurationProperties(prefix = "bpmn.flows")
public record BpmnFlowsProperties(@DefaultValue("") String internationalRemittancePayer) {
}
