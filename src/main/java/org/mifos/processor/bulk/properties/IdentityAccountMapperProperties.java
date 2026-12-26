package org.mifos.processor.bulk.properties;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Everything under {@code identity_account_mapper}.
 *
 * <p>
 * The keys in application.yaml use underscores where the rest of the file uses dashes. The prefix here is the canonical
 * dashed form; Spring's relaxed binding matches it to the underscored keys, and a test pins that so the spelling in the
 * YAML can stay exactly as it is.
 *
 * <p>
 * Before this class, {@code identity_account_mapper.hostname} was read by five separate {@code @Value} fields under
 * three different names - identityURL, identityMapperURL, identityEndpoint - which is how you end up unsure whether two
 * classes are talking to the same host.
 *
 * <p>
 * {@code batch-lookup-max-attempts} and {@code batch-lookup-retry-delay}: when account-mapper's account check can't
 * reach the AMS it fails the batch lookup as {@code ACCOUNT_VALIDATION_UNAVAILABLE}. The lookup is tried this many
 * times in all, waiting the delay before the second attempt and twice as long before each one after; then the batch
 * fails as {@code BATCH_ACCOUNT_LOOKUP_FAILED} (PHEE-505).
 */
@Validated
@ConfigurationProperties(prefix = "identity-account-mapper")
public record IdentityAccountMapperProperties(@NotNull String hostname, @NotNull String accountLookup,
        @NotNull String accountLookupCallback, @NotNull String batchAccountLookup, @NotNull String batchAccountLookupCallback,
        @DefaultValue("3") @Min(1) int batchLookupMaxAttempts, @DefaultValue("10s") Duration batchLookupRetryDelay) {
}
