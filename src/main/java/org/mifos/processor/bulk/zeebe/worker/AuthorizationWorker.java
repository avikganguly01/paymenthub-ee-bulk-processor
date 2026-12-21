package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.APPROVED_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.AUTHORIZATION_ACCEPTED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.AUTHORIZATION_FAIL_REASON;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.AUTHORIZATION_RESPONSE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.AUTHORIZATION_STATUS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.AUTHORIZATION_SUCCESSFUL;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_PLATFORM_TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PAYER_IDENTIFIER_TYPE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TOTAL_AMOUNT;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.util.StringUtils;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.mifos.processor.bulk.properties.BatchAuthorizationProperties;
import org.mifos.processor.bulk.properties.BatchAuthorizerSettings;
import org.mifos.processor.bulk.properties.MockPaymentSchemaProperties;
import org.mifos.processor.bulk.schema.AuthorizationRequest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

@Component
public class AuthorizationWorker extends BaseWorker {

    private String callbackURLPath;

    private BatchAuthorizationProperties batchAuthorization;

    // the deprecated mock-payment-schema.* names, read only as fallbacks (PHEE-411)
    private MockPaymentSchemaProperties oldSettings;

    private BatchAuthorizerSettings authorizer;

    private static final String X_CLIENT_CORRELATION_ID = "X-Client-Correlation-ID";

    private static final String X_CALLBACK_URL = "X-CallbackURL";

    @Autowired
    ObjectMapper objectMapper;

    @Override
    public void setup() {
        authorizer = BatchAuthorizerSettings.from(batchAuthorization, oldSettings);
        authorizer.warnings().forEach(logger::warn);
        // the service still starts, so its other workers run, but says at once why every batch will
        // raise an incident (PHEE-411)
        if (workerConfig.isAuthorizationWorkerEnabled && !authorizer.hasAuthorizer()) {
            logger.error(noAuthorizerMessage());
        }
        newWorker(Worker.AUTHORIZATION, (client, job) -> {
            logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
            Map<String, Object> variables = job.getVariablesAsMap();

            if (!workerConfig.isAuthorizationWorkerEnabled) {
                variables.put(AUTHORIZATION_SUCCESSFUL, true);
                client.newCompleteCommand(job.getKey()).variables(variables).send();
                return;
            }

            // no default authorizer any more (it was mock-payment-schema): retrying can't supply one, so the job raises
            // an incident that names the setting (PHEE-411)
            if (!authorizer.hasAuthorizer()) {
                client.newFailCommand(job.getKey()).retries(0).errorMessage(noAuthorizerMessage()).send().join();
                return;
            }

            // names only: the values include payer and payee identifiers (PHEE-515)
            logger.debug("Variables: {}", variables.keySet());

            String payerIdentifier = (String) variables.get("payerIdentifier");
            String totalBatchAmount = amountToAuthorize(variables);
            String currency = (String) variables.get("currency");

            String batchId = (String) variables.get(BATCH_ID);
            String clientCorrelationId = Long.toString(job.getKey());

            // no single payer or currency: the payer's bank has nothing to check, so the batch is declined here, by
            // the same message an N from the bank sends, rather than asking about a null payer (PHEE-493)
            String unauthorizable = whyUnauthorizable(payerIdentifier, currency);
            if (unauthorizable != null) {
                logger.warn("Batch {}: not sent for authorization: {}", batchId, unauthorizable);
                variables.put(APPROVED_AMOUNT, totalBatchAmount);
                variables.put(CLIENT_CORRELATION_ID, clientCorrelationId);
                variables.put(AUTHORIZATION_ACCEPTED, false);
                client.newCompleteCommand(job.getKey()).variables(variables).send().join();
                zeebeClient.newPublishMessageCommand().messageName(AUTHORIZATION_RESPONSE).correlationKey(clientCorrelationId)
                        .timeToLive(Duration.ofMinutes(5)).variables(declined(clientCorrelationId, unauthorizable)).send();
                return;
            }

            AuthorizationRequest requestPayload = new AuthorizationRequest(batchId, payerIdentifier, currency, totalBatchAmount,
                    (String) variables.get(PAYER_IDENTIFIER_TYPE));
            HttpStatus httpStatus = invokeBatchAuthorizationApi(batchId, requestPayload, clientCorrelationId,
                    (String) variables.get(TENANT_ID));

            logger.info("Httpstatus: {}", httpStatus);

            variables.put(APPROVED_AMOUNT, totalBatchAmount);
            variables.put(CLIENT_CORRELATION_ID, clientCorrelationId);
            variables.put(AUTHORIZATION_ACCEPTED, httpStatus.is2xxSuccessful());
            client.newCompleteCommand(job.getKey()).variables(variables).send();
        });
    }

    /** The incident's message when authorization is on and no authorizer is configured. */
    static String noAuthorizerMessage() {
        return "No batch authorizer is configured (" + BatchAuthorizerSettings.CONTACTPOINT
                + "): set it, or turn authorization off (config.authorization.enabled)";
    }

    /** Null when the batch names one payer and one currency; otherwise why its payer's bank can't be asked. */
    static String whyUnauthorizable(String payerIdentifier, String currency) {
        if (payerIdentifier == null || payerIdentifier.isBlank()) {
            return "The batch has no single payer (its rows name more than one), so its payer's bank can't authorize it";
        }
        if (currency == null || currency.isBlank()) {
            return "The batch has no currency, so its payer's bank can't authorize it";
        }
        return null;
    }

    /** The variables of a decline, as the authorization callback sets them for an N. */
    static Map<String, Object> declined(String clientCorrelationId, String reason) {
        Map<String, Object> declined = new HashMap<>();
        declined.put(AUTHORIZATION_SUCCESSFUL, false);
        declined.put(CLIENT_CORRELATION_ID, clientCorrelationId);
        declined.put(AUTHORIZATION_STATUS, "N");
        declined.put(AUTHORIZATION_FAIL_REASON, reason);
        declined.put(APPROVED_AMOUNT, 0);
        return declined;
    }

    /**
     * The amount the payer's bank is asked to authorize: the approved total from the party lookup
     * ({@code totalApprovedAmount}), or the batch total ({@code totalAmount}) when no lookup ran. This read
     * {@code "partyLookupSuccessfulTransactionAmount"}, a name nothing sets, so every batch was authorized for 0.
     *
     * @throws IllegalStateException
     *             naming the variables, if neither is set: the job fails rather than authorizing an unknown amount
     */
    static String amountToAuthorize(Map<String, Object> variables) {
        for (String name : new String[] { PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_AMOUNT, TOTAL_AMOUNT }) {
            Object value = variables.get(name);
            if (value != null && !value.toString().isBlank()) {
                // a plain decimal string since PHEE-531; a number in older process instances
                return new BigDecimal(value.toString().trim()).toPlainString();
            }
        }
        throw new IllegalStateException("missing Zeebe variable " + PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_AMOUNT + " (or " + TOTAL_AMOUNT
                + "): no amount to authorize");
    }

    /**
     * The request's headers. {@code Platform-TenantId} names the payer's bank tenant, where an authorizer that holds
     * accounts (connector-ams-mifosx, PHEE-493) looks the payer up.
     */
    static HttpHeaders authorizationHeaders(String clientCorrelationId, String callbackUrl, String tenant) {
        HttpHeaders headers = new HttpHeaders();
        // without it, RestTemplate picks the XML converter (jackson-dataformat-xml is on the classpath) and the
        // authorizer gets XML (PHEE-493)
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.add(X_CLIENT_CORRELATION_ID, clientCorrelationId);
        headers.add(X_CALLBACK_URL, callbackUrl);
        if (tenant != null && !tenant.isBlank()) {
            headers.add(HEADER_PLATFORM_TENANT_ID, tenant);
        }
        return headers;
    }

    /**
     * Where a batch's authorization is requested: the authorizer's base URL and path, the batch ID, then the command.
     */
    static String authorizationUrl(BatchAuthorizerSettings settings, String batchId) {
        return settings.contactpoint() + settings.endpoint() + batchId + "?command=authorize";
    }

    private HttpStatus invokeBatchAuthorizationApi(String batchId, AuthorizationRequest requestPayload, String clientCorrelationId,
            String tenant) throws JsonProcessingException {
        logger.info("Calling auth API");
        if (StringUtils.isBlank(requestPayload.getAmount())) {
            requestPayload.setAmount("0");
        }
        RestTemplate restTemplate = new RestTemplate();
        HttpHeaders headers = authorizationHeaders(clientCorrelationId, callbackURLPath, tenant);

        HttpEntity<AuthorizationRequest> requestEntity = new HttpEntity<>(requestPayload, headers);
        String endpoint = authorizationUrl(authorizer, batchId);

        logger.debug("Auth API request headers: {}", headers);
        logger.info("Batch authorization endpoint: {}", endpoint);
        // the payload names the payer: personal data stays out of the log (PHEE-515)
        ResponseEntity<String> responseEntity = restTemplate.exchange(endpoint, HttpMethod.POST, requestEntity, String.class);
        // Spring 6: getStatusCode() returns HttpStatusCode; convert to keep the HttpStatus signature
        return HttpStatus.valueOf(responseEntity.getStatusCode().value());
    }

    /**
     * The deprecated {@code mock-payment-schema.*} names, read only when the new ones are blank (PHEE-411). Named after
     * the class, so a subclass's can't override it.
     */
    @Autowired
    void useMockPaymentSchemaPropertiesForAuthorizationWorker(MockPaymentSchemaProperties mockPaymentSchema) {
        this.oldSettings = mockPaymentSchema;
    }

    /**
     * From {@link BatchAuthorizationProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so
     * a subclass's can't override it.
     */
    @Autowired
    void useBatchAuthorizationPropertiesForAuthorizationWorker(BatchAuthorizationProperties batchAuthorization) {
        this.callbackURLPath = batchAuthorization.callbackUrl();
        this.batchAuthorization = batchAuthorization;
    }
}
