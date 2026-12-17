package org.mifos.processor.bulk.properties;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.Name;
import org.springframework.validation.annotation.Validated;

/**
 * {@code cloud.aws.*}: the S3 (MinIO) store for batch files (PHEE-547: five {@code @Value} injections). The credentials
 * come from {@code AWS_ACCESS_KEY} / {@code AWS_SECRET_KEY} through the shipped yaml.
 */
@Validated
@ConfigurationProperties(prefix = "cloud.aws")
public record AwsProperties(@NotBlank String s3BaseUrl, @NotNull @Valid Credentials credentials, @NotNull @Valid Region region) {

    public record Credentials(@NotBlank String accessKey, @NotBlank String secretKey) {

        /** The secret stays out of logs and error messages. */
        @Override
        public String toString() {
            return "Credentials[accessKey=" + accessKey + ", secretKey=****]";
        }
    }

    /** {@code region.static}: {@code static} is a Java keyword, so the component has another name. */
    public record Region(@Name("static") @NotBlank String staticRegion) {
    }
}
