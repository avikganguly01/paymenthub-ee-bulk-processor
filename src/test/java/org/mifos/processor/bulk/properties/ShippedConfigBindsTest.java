package org.mifos.processor.bulk.properties;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.autoconfigure.validation.ValidationAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

/**
 * Every property these records ask for has to be there, or the processor must refuse to start and say which one is
 * missing. That is what the plain {@code @Value} declarations did before they were replaced, so these tests hold the
 * replacement to the same promise, and they read the real application.yaml rather than a copy of it.
 *
 * <p>
 * These two records ({@code operations-app}, {@code identity-account-mapper}) accept an empty value, as before: their
 * fields are {@code @NotNull}, not {@code @NotBlank}. The records for bulk-processor's other settings refuse an empty
 * required value; {@link RequiredSettingsTest} covers them.
 * </p>
 */
class ShippedConfigBindsTest {

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties({ OperationsAppProperties.class, IdentityAccountMapperProperties.class })
    static class AllRecords {}

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OperationsAppProperties.class)
    static class OnlyOperationsApp {}

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(IdentityAccountMapperProperties.class)
    static class OnlyIdentityAccountMapper {}

    /** One configuration class per record, keyed by the prefix that record binds. */
    private static final Map<String, Class<?>> ONE_RECORD_EACH = Map.of("operations-app", OnlyOperationsApp.class,
            "identity-account-mapper", OnlyIdentityAccountMapper.class);

    private ApplicationContextRunner runner() {
        return new ApplicationContextRunner().withConfiguration(
                AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class, ValidationAutoConfiguration.class));
    }

    private ApplicationContextRunner withShippedYaml() {
        return runner().withInitializer(new ConfigDataApplicationContextInitializer());
    }

    @Test
    void theShippedApplicationYamlFillsEveryFieldButTheCredentials() {
        // the BFF credentials have no defaults (PHEE-515): a deployment sets them
        withShippedYaml().withUserConfiguration(AllRecords.class)
                .withPropertyValues("operations-app.username=ops-user", "operations-app.password=ops-pass").run(context -> {
                    assertThat(context).hasNotFailed();
                    OperationsAppProperties operations = context.getBean(OperationsAppProperties.class);
                    assertThat(operations.username()).isEqualTo("ops-user");
                    assertThat(operations.clientId()).isEqualTo("client");
                    assertThat(operations.clientSecret()).isEmpty();
                    assertThat(operations.authUrl()).isEqualTo("https://ops-bk.mifos.gazelle.localhost/oauth/token");
                    assertThat(operations.batchSummaryUrl()).isEqualTo("https://ops-bk.mifos.gazelle.localhost/api/v1/batch");
                    assertThat(operations.batchTransactionUrl())
                            .isEqualTo("https://ops-bk.mifos.gazelle.localhost/api/v1/batch/transactions");
                    assertThat(operations.batchAggregateUrl()).isEqualTo("https://ops-bk.mifos.gazelle.localhost/api/v1/batch/");
                    // application.yaml spells these with underscores: identity_account_mapper.account_lookup and so on
                    IdentityAccountMapperProperties mapper = context.getBean(IdentityAccountMapperProperties.class);
                    assertThat(mapper.hostname()).isEqualTo("http://paymenthub-ee-account-mapper:80");
                    assertThat(mapper.accountLookup()).isEqualTo("/beneficiary");
                    assertThat(mapper.accountLookupCallback()).isEqualTo("/accountLookupCallback");
                    assertThat(mapper.batchAccountLookup()).isEqualTo("/accountLookup");
                    assertThat(mapper.batchAccountLookupCallback()).isEqualTo("/batchAccountLookupCallback");
                    // PHEE-505: an unavailable AMS is retried twice, after 10 s and 20 s
                    assertThat(mapper.batchLookupMaxAttempts()).isEqualTo(3);
                    assertThat(mapper.batchLookupRetryDelay()).isEqualTo(java.time.Duration.ofSeconds(10));
                });
    }

    @Test
    void theShippedApplicationYamlAloneDoesNotStartWithoutTheBffCredentials() {
        withShippedYaml().withUserConfiguration(OnlyOperationsApp.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasStackTraceContaining("Binding validation errors on operations-app")
                    .hasStackTraceContaining("username").hasStackTraceContaining("password");
        });
    }

    @Test
    void everyRecordRefusesToStartWhenItsSectionIsMissing() {
        ONE_RECORD_EACH.forEach((prefix, configuration) -> runner().withUserConfiguration(configuration).run(context -> {
            assertThat(context).as("context with nothing configured under '%s'", prefix).hasFailed();
            assertThat(context.getStartupFailure()).as("failure for '%s'", prefix).hasStackTraceContaining("BindValidationException")
                    .hasStackTraceContaining("Binding validation errors on " + prefix);
        }));
    }

    @Test
    void aMissingKeyInsideAGroupStopsStartup() {
        // only endpoints.auth is missing, so this checks that @Valid reaches the nested record
        runner().withUserConfiguration(OnlyOperationsApp.class)
                .withPropertyValues("operations-app.contactpoint=http://ops", "operations-app.username=u", "operations-app.password=p",
                        "operations-app.endpoints.batch-transaction=/t", "operations-app.endpoints.batch-summary=/s",
                        "operations-app.endpoints.batch-aggregate=/a")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("Binding validation errors on operations-app")
                            .hasStackTraceContaining("endpoints.auth");
                });
    }

    @Test
    void aValueSetToNothingOnAStringFieldIsAcceptedJustAsItWasBefore() {
        withShippedYaml().withUserConfiguration(OnlyIdentityAccountMapper.class)
                .withPropertyValues("identity_account_mapper.account_lookup_callback=").run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(IdentityAccountMapperProperties.class).accountLookupCallback()).isEmpty();
                });
    }
}
