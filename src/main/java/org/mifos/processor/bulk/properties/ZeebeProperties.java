package org.mifos.processor.bulk.properties;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * {@code zeebe.*}: the gateway and the client's threads and job limits (PHEE-547: five {@code @Value} injections).
 */
@Validated
@ConfigurationProperties(prefix = "zeebe")
public record ZeebeProperties(@NotNull @Valid Broker broker, @NotNull @Valid Client client) {

    public record Broker(@NotBlank String contactpoint) {
    }

    public record Client(@DefaultValue("50") int maxExecutionThreads, @DefaultValue("10") int pollInterval,
            @DefaultValue("1000") int evenlyAllocatedMaxJobs) {
    }
}
