package org.mifos.processor.bulk.properties;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/**
 * PHEE-547: which environment variable names reach {@code config.*}, for {@code @Value} (the old code) and for
 * {@link BatchFlowProperties} (the new). Gazelle sets these on bulk-processor's CR.
 */
class BatchFlowPropertiesBindingTest {

    private static StandardEnvironment environmentWith(Map<String, Object> variables) {
        StandardEnvironment environment = new StandardEnvironment();
        MutablePropertySources sources = environment.getPropertySources();
        sources.remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
        sources.remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
        sources.addFirst(new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, variables));
        // as Spring Boot does for every application: @Value lookups then go through the canonical mapping too
        ConfigurationPropertySources.attach(environment);
        return environment;
    }

    private static Map<String, Object> shipped(Map<String, Object> extra) {
        Map<String, Object> all = new java.util.HashMap<>(Map.of("CONFIG_BATCHAGGREGATE_ENABLE", "true", "CONFIG_PARTYLOOKUP_ENABLE",
                "true", "CONFIG_AUTHORIZATION_ENABLED", "true", "CONFIG_APPROVAL_ENABLE", "false", "CONFIG_ORDERING_ENABLE", "true",
                "CONFIG_SPLITTING_ENABLE", "true", "CONFIG_FORMATTING_ENABLE", "false", "CONFIG_MERGEBACK_ENABLE", "true",
                "CONFIG_DEDUPLICATION_ENABLED", "true", "CONFIG_COMPLETIONTHRESHOLDCHECK_ENABLE", "true"));
        all.putAll(extra);
        return all;
    }

    @Test
    void theCanonicalNamesBindForTheTypedPropertiesAndForValue() {
        StandardEnvironment environment = environmentWith(shipped(Map.of("CONFIG_SPLITTING_SUBBATCHSIZE", "2",
                "CONFIG_COMPLETIONTHRESHOLDCHECK_COMPLETIONTHRESHOLD", "90", "CONFIG_ORDERING_FIELD", "payerIdentifier")));

        BatchFlowProperties config = Binder.get(environment).bind("config", BatchFlowProperties.class).get();

        assertThat(config.splitting().subBatchSize()).isEqualTo(2);
        assertThat(config.completionThresholdCheck().completionThreshold()).isEqualTo(90);
        assertThat(config.completionThresholdCheck().enable()).isTrue();
        assertThat(config.ordering().field()).isEqualTo("payerIdentifier");
        assertThat(config.deduplication().enabled()).isTrue();
        // and an image still on @Value reads the same names: Gazelle's CR can switch to them first
        assertThat(environment.getProperty("config.splitting.sub-batch-size")).isEqualTo("2");
        assertThat(environment.getProperty("config.completion-threshold-check.completion-threshold")).isEqualTo("90");
    }

    @Test
    void gazellesUnderscoredNamesBindToo() {
        // Gazelle's CR writes dashed properties with underscores; Spring Boot 3 maps those to the typed properties as
        // well, so switching from @Value needs no CR change
        StandardEnvironment environment = environmentWith(shipped(Map.of("CONFIG_SPLITTING_SUB_BATCH_SIZE", "2",
                "CONFIG_COMPLETION_THRESHOLD_CHECK_ENABLE", "false", "CONFIG_COMPLETION_THRESHOLD_CHECK_COMPLETION_THRESHOLD", "80")));

        BatchFlowProperties config = Binder.get(environment).bind("config", BatchFlowProperties.class).get();

        assertThat(config.splitting().subBatchSize()).isEqualTo(2);
        assertThat(config.completionThresholdCheck().completionThreshold()).isEqualTo(80);
        assertThat(environment.getProperty("config.splitting.sub-batch-size")).isEqualTo("2");
    }

    @Test
    void theShippedApplicationYamlBinds() throws Exception {
        StandardEnvironment environment = environmentWith(Map.of());
        new org.springframework.boot.env.YamlPropertySourceLoader()
                .load("shipped", new org.springframework.core.io.ClassPathResource("application.yaml"))
                .forEach(environment.getPropertySources()::addLast);

        BatchFlowProperties config = Binder.get(environment).bind("config", BatchFlowProperties.class).get();

        assertThat(config.minimumSuccessfulTxRatio()).isEqualTo(0.90);
        assertThat(config.ordering().field()).isEqualTo("payerIdentifier");
        assertThat(config.splitting().subBatchSize()).isEqualTo(5);
        assertThat(config.completionThresholdCheck().maxRetry()).isEqualTo(10);
        assertThat(config.deduplication().enabled()).isTrue();
        assertThat(config.formatting().standard()).isEqualTo("DEFAULT");
    }

    @Test
    void theShippedStorageSettingsBind() throws Exception {
        StandardEnvironment environment = environmentWith(Map.of("AWS_ACCESS_KEY", "key", "AWS_SECRET_KEY", "s3cr3t-value"));
        new org.springframework.boot.env.YamlPropertySourceLoader()
                .load("shipped", new org.springframework.core.io.ClassPathResource("application.yaml"))
                .forEach(environment.getPropertySources()::addLast);
        Binder binder = Binder.get(environment);

        AwsProperties aws = binder.bind("cloud.aws", AwsProperties.class).get();
        ApplicationProperties application = binder.bind("application", ApplicationProperties.class).get();

        assertThat(application.bucketName()).isEqualTo("paymenthub-ee");
        assertThat(aws.s3BaseUrl()).isEqualTo("http://minio.paymenthub.svc.cluster.local:9000");
        assertThat(aws.region().staticRegion()).isEqualTo("us-east-1");
        assertThat(aws.credentials().accessKey()).isEqualTo("key");
        assertThat(aws.credentials().toString()).doesNotContain("s3cr3t-value");
        assertThat(aws.credentials().secretKey()).isEqualTo("s3cr3t-value");
    }

    @Test
    void theShippedCallbackCsvPollingAndZeebeSettingsBind() throws Exception {
        StandardEnvironment environment = environmentWith(Map.of("ZEEBE_BROKER_CONTACTPOINT", "paymenthub-infra-zeebe-gateway:26500",
                "CALLBACK_ALLOWED_HOSTS", "paymenthub-ee-connector-mock-payment-schema"));
        new org.springframework.boot.env.YamlPropertySourceLoader()
                .load("shipped", new org.springframework.core.io.ClassPathResource("application.yaml"))
                .forEach(environment.getPropertySources()::addLast);
        Binder binder = Binder.get(environment);

        CallbackProperties callback = binder.bind("callback", CallbackProperties.class).get();
        CsvProperties csv = binder.bind("csv", CsvProperties.class).get();
        PollingApiProperties polling = binder.bind("pollingapi", PollingApiProperties.class).get();
        ZeebeProperties zeebe = binder.bind("zeebe", ZeebeProperties.class).get();

        assertThat(callback.maxRetry()).isEqualTo(3);
        assertThat(callback.allowedHosts()).isEqualTo("paymenthub-ee-connector-mock-payment-schema");
        assertThat(callback.blockLocalAddresses()).isTrue();
        assertThat(csv.columnNames()).hasSize(10).startsWith("id", "request_id");
        assertThat(csv.size()).isEqualTo(100000);
        assertThat(polling.path()).isEqualTo("/batch/Summary/");
        assertThat(polling.timer()).isEqualTo("120");
        assertThat(zeebe.broker().contactpoint()).isEqualTo("paymenthub-infra-zeebe-gateway:26500");
        assertThat(zeebe.client().evenlyAllocatedMaxJobs()).isEqualTo(1000);
    }

    @Test
    void theShippedRemainingSettingsBind() throws Exception {
        StandardEnvironment environment = environmentWith(Map.of("BULK_PROCESSOR_HOSTNAME", "http://paymenthub-ee-bulk-processor:8443"));
        new org.springframework.boot.env.YamlPropertySourceLoader()
                .load("shipped", new org.springframework.core.io.ClassPathResource("application.yaml"))
                .forEach(environment.getPropertySources()::addLast);
        Binder binder = Binder.get(environment);

        assertThat(binder.bind("bpmn.flows", BpmnFlowsProperties.class).get().internationalRemittancePayer())
                .isEqualTo("international_remittance_payer_process-{dfspid}");
        assertThat(binder.bind("pubsub", PubSubProperties.class).get().room().roomClass()).isEqualTo("GOV");
        assertThat(binder.bind("security-server", SecurityServerProperties.class).get().endpoints().subs()).isEqualTo("/room/subs");
        KafkaProperties kafka = binder.bind("kafka", KafkaProperties.class).get();
        assertThat(kafka.bootstrapAddress()).isEqualTo("kafka:9092");
        assertThat(kafka.topic().gsma().name()).isEqualTo("gsma");
        assertThat(kafka.topic().gsma().payeeFsp()).isEqualTo("bluebank");
        assertThat(kafka.topic().slcb().name()).isEqualTo("slcb");
        // PHEE-411: no authorizer by default, and nothing set under the deprecated mock-payment-schema.* names
        assertThat(binder.bind("batch-authorization", BatchAuthorizationProperties.class).get().contactpoint()).isEmpty();
        assertThat(binder.bind("mock-payment-schema", MockPaymentSchemaProperties.class).isBound()).isFalse();
        assertThat(binder.bind("camel", CamelServerProperties.class).get().disableSsl()).isFalse();
        assertThat(binder.bind("gov-stack-client", GovStackClientProperties.class).get().headerValue()).isEqualTo("PAYMENT-BB");
        assertThat(binder.bind("channel", ChannelProperties.class).get().hostname())
                .isEqualTo("https://paymenthub-ee-connector-channel:8443");
        assertThat(binder.bind("bulk-processor", BulkProcessorProperties.class).get().hostname())
                .isEqualTo("http://paymenthub-ee-bulk-processor:8443");
        assertThat(binder.bind("batch-authorization", BatchAuthorizationProperties.class).get().callbackUrl()).startsWith("https://");
        assertThat(binder.bindOrCreate("cloud.azure.blob", AzureProperties.class).connectionString()).isEmpty();
    }
}
