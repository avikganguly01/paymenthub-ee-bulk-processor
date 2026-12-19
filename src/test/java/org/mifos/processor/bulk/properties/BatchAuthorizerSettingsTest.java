package org.mifos.processor.bulk.properties;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/**
 * PHEE-411: the batch-authorization.* names, the deprecated mock-payment-schema.* fallbacks, which one wins, and the
 * environment variables a deployment sets (Gazelle's CR sets MOCK_PAYMENT_SCHEMA_CONTACTPOINT today).
 */
class BatchAuthorizerSettingsTest {

    @Test
    void theNewNamesAreUsed_withNoWarning() {
        BatchAuthorizerSettings settings = BatchAuthorizerSettings.resolve("http://ams", "", "/authorize/", "");

        assertThat(settings.contactpoint()).isEqualTo("http://ams");
        assertThat(settings.endpoint()).isEqualTo("/authorize/");
        assertThat(settings.hasAuthorizer()).isTrue();
        assertThat(settings.warnings()).isEmpty();
    }

    @Test
    void theOldNamesStillWork_withADeprecationWarningEach() {
        BatchAuthorizerSettings settings = BatchAuthorizerSettings.resolve("", "http://mock", null, "/old/");

        assertThat(settings.contactpoint()).isEqualTo("http://mock");
        assertThat(settings.endpoint()).isEqualTo("/old/");
        assertThat(settings.warnings()).containsExactly(
                "mock-payment-schema.contactpoint is deprecated and will be removed: set batch-authorization.contactpoint instead",
                "mock-payment-schema.endpoints.authorization is deprecated and will be removed: set batch-authorization.endpoint instead");
    }

    @Test
    void whenBothAreSetTheNewNameWins_andTheOldOneIsReportedAsIgnored() {
        BatchAuthorizerSettings settings = BatchAuthorizerSettings.resolve("http://ams", "http://mock", "", "");

        assertThat(settings.contactpoint()).isEqualTo("http://ams");
        assertThat(settings.warnings()).containsExactly(
                "mock-payment-schema.contactpoint is deprecated and ignored, because batch-authorization.contactpoint is set: remove it");
    }

    @Test
    void withNothingSetThereIsNoAuthorizer_andTheEndpointIsTheDefault() {
        BatchAuthorizerSettings settings = BatchAuthorizerSettings.resolve(null, null, null, null);

        assertThat(settings.hasAuthorizer()).isFalse();
        assertThat(settings.endpoint()).isEqualTo("/batches/");
        assertThat(settings.warnings()).isEmpty();
    }

    @Test
    void theOldEnvironmentVariableStillReachesTheAuthorizer() {
        BatchAuthorizerSettings settings = fromEnvironment(Map.of("BATCH_AUTHORIZATION_CALLBACK_URL", "http://bp/authorization/callback",
                "MOCK_PAYMENT_SCHEMA_CONTACTPOINT", "http://paymenthub-ee-connector-ams-mifosx:8080"));

        assertThat(settings.contactpoint()).isEqualTo("http://paymenthub-ee-connector-ams-mifosx:8080");
        assertThat(settings.endpoint()).isEqualTo("/batches/");
        assertThat(settings.warnings()).hasSize(1);
    }

    @Test
    void theNewEnvironmentVariableWinsOverTheOldOne() {
        BatchAuthorizerSettings settings = fromEnvironment(Map.of("BATCH_AUTHORIZATION_CALLBACK_URL", "http://bp/authorization/callback",
                "BATCH_AUTHORIZATION_CONTACTPOINT", "http://ams", "MOCK_PAYMENT_SCHEMA_CONTACTPOINT", "http://mock"));

        assertThat(settings.contactpoint()).isEqualTo("http://ams");
        assertThat(settings.warnings()).containsExactly(
                "mock-payment-schema.contactpoint is deprecated and ignored, because batch-authorization.contactpoint is set: remove it");
    }

    @Test
    void theOldEndpointEnvironmentVariableStillSetsThePath() {
        BatchAuthorizerSettings settings = fromEnvironment(Map.of("BATCH_AUTHORIZATION_CALLBACK_URL", "http://bp/authorization/callback",
                "BATCH_AUTHORIZATION_CONTACTPOINT", "http://ams", "MOCK_PAYMENT_SCHEMA_ENDPOINTS_AUTHORIZATION", "/old/"));

        assertThat(settings.endpoint()).isEqualTo("/old/");
        assertThat(settings.warnings()).containsExactly(
                "mock-payment-schema.endpoints.authorization is deprecated and will be removed: set batch-authorization.endpoint instead");
    }

    private static BatchAuthorizerSettings fromEnvironment(Map<String, Object> variables) {
        StandardEnvironment environment = new StandardEnvironment();
        // in place of the real environment, under its name, so the binder maps the variables as it does in a pod
        // (nested names such as mock-payment-schema.endpoints.authorization need that)
        environment.getPropertySources().replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, variables));
        Binder binder = new Binder(ConfigurationPropertySources.get(environment));
        BatchAuthorizationProperties settings = binder.bindOrCreate("batch-authorization", BatchAuthorizationProperties.class);
        MockPaymentSchemaProperties oldSettings = binder.bindOrCreate("mock-payment-schema", MockPaymentSchemaProperties.class);
        return BatchAuthorizerSettings.from(settings, oldSettings);
    }
}
