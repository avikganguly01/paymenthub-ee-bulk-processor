package org.mifos.processor.bulk.properties;

import java.util.ArrayList;
import java.util.List;

/**
 * Where bulk-processor asks the payer's bank to authorize a batch (GovStack getAuthorization, spec v3.0 section 9.1.3).
 * The settings were named after mock-payment-schema ({@code mock-payment-schema.*}); they are
 * {@code batch-authorization.*} now (PHEE-411). The old names still work for one release and give a deprecation
 * warning. If both are set, the new name wins. There is no default authorizer: the old default was the mock.
 *
 * @param contactpoint
 *            the authorizer's base URL, or blank when none is configured
 * @param endpoint
 *            the path a batch's ID is appended to
 * @param warnings
 *            one message per old name still in use
 */
public record BatchAuthorizerSettings(String contactpoint, String endpoint, List<String> warnings) {

    public static final String CONTACTPOINT = "batch-authorization.contactpoint";
    public static final String ENDPOINT = "batch-authorization.endpoint";
    static final String OLD_CONTACTPOINT = "mock-payment-schema.contactpoint";
    static final String OLD_ENDPOINT = "mock-payment-schema.endpoints.authorization";
    static final String DEFAULT_ENDPOINT = "/batches/";

    public BatchAuthorizerSettings {
        warnings = List.copyOf(warnings);
    }

    /**
     * No authorizer configured: authorization can't run, and the job raises an incident naming {@link #CONTACTPOINT}.
     */
    public boolean hasAuthorizer() {
        return !isBlank(contactpoint);
    }

    /** From the new names, falling back to the old (deprecated) ones, then to the default endpoint. */
    public static BatchAuthorizerSettings from(BatchAuthorizationProperties settings, MockPaymentSchemaProperties oldSettings) {
        return resolve(settings.contactpoint(), oldSettings == null ? null : oldSettings.contactpoint(), settings.endpoint(),
                oldSettings == null || oldSettings.endpoints() == null ? null : oldSettings.endpoints().authorization());
    }

    /** The settings from the new names, falling back to the old ones, then to the default endpoint. */
    public static BatchAuthorizerSettings resolve(String contactpoint, String oldContactpoint, String endpoint, String oldEndpoint) {
        List<String> warnings = new ArrayList<>();
        String resolvedContactpoint = pick(contactpoint, oldContactpoint, CONTACTPOINT, OLD_CONTACTPOINT, warnings);
        String resolvedEndpoint = pick(endpoint, oldEndpoint, ENDPOINT, OLD_ENDPOINT, warnings);
        return new BatchAuthorizerSettings(resolvedContactpoint == null ? "" : resolvedContactpoint,
                resolvedEndpoint == null ? DEFAULT_ENDPOINT : resolvedEndpoint, warnings);
    }

    private static String pick(String value, String oldValue, String name, String oldName, List<String> warnings) {
        if (isBlank(oldValue)) {
            return isBlank(value) ? null : value;
        }
        if (isBlank(value)) {
            warnings.add(oldName + " is deprecated and will be removed: set " + name + " instead");
            return oldValue;
        }
        warnings.add(oldName + " is deprecated and ignored, because " + name + " is set: remove it");
        return value;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
