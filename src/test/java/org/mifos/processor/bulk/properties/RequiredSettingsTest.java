package org.mifos.processor.bulk.properties;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.autoconfigure.validation.ValidationAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

/**
 * The records that replaced bulk-processor's other {@code @Value} settings (PHEE-547) validate: the shipped
 * application.yaml satisfies them all, and a required setting overridden with nothing stops startup and names the
 * setting, where {@code @Value} used to inject the empty value and fail later.
 */
class RequiredSettingsTest {

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties({ BatchFlowProperties.class, ApplicationProperties.class, AwsProperties.class, CallbackProperties.class,
            CsvProperties.class, PollingApiProperties.class, ZeebeProperties.class, AzureProperties.class,
            BatchAuthorizationProperties.class, BpmnFlowsProperties.class, BulkProcessorProperties.class, TlsProperties.class,
            ChannelProperties.class, GovStackClientProperties.class, KafkaProperties.class, MockPaymentSchemaProperties.class,
            PubSubProperties.class, SecurityServerProperties.class })
    static class TypedRecords {}

    private ApplicationContextRunner withShippedYaml() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(ConfigurationPropertiesAutoConfiguration.class, ValidationAutoConfiguration.class))
                .withInitializer(new ConfigDataApplicationContextInitializer()).withUserConfiguration(TypedRecords.class);
    }

    @Test
    void theShippedApplicationYamlSatisfiesEveryRecord() {
        withShippedYaml().run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(CsvProperties.class).columnNames()).hasSize(10);
            assertThat(context.getBean(KafkaProperties.class).topic().slcb().name()).isEqualTo("slcb");
        });
    }

    @ParameterizedTest(name = "{0} set to \"{1}\"")
    @CsvSource(delimiter = '|', value = { "application.bucket-name|''|application|bucketName", "cloud.aws.s3BaseUrl|''|cloud.aws|s3BaseUrl",
            "cloud.aws.credentials.access-key|''|cloud.aws|credentials.accessKey",
            "cloud.aws.credentials.secret-key|''|cloud.aws|credentials.secretKey", "cloud.aws.region.static|''|cloud.aws|region.static",
            "channel.hostname|''|channel|hostname", "bulk-processor.hostname|''|bulk-processor|hostname",
            "batch-authorization.callback-url|''|batch-authorization|callbackUrl", "pollingapi.path|''|pollingapi|path",
            "zeebe.broker.contactpoint|''|zeebe|broker.contactpoint", "kafka.bootstrapAddress|''|kafka|bootstrapAddress",
            "kafka.topic.gsma.name|''|kafka|topic.gsma.name", "csv.columnNames|''|csv|columnNames",
            "csv.columnNames|'id,amount,'|csv|columnNames[2]" })
    void aRequiredSettingSetToNothingStopsStartupAndIsNamed(String key, String value, String prefix, String field) {
        withShippedYaml().withPropertyValues(key + "=" + value).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasStackTraceContaining("Binding validation errors on " + prefix)
                    .hasStackTraceContaining(field);
        });
    }
}
