package org.mifos.processor.bulk.operations;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_PLATFORM_TENANT_ID;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.URLEncoder;
import java.time.Instant;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.properties.OperationsAppProperties;
import org.mifos.processor.bulk.schema.BatchDTO;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClient.RequestHeadersSpec;
import org.springframework.web.client.RestClient.RequestHeadersSpec.ExchangeFunction;
import org.springframework.web.client.RestClientResponseException;

/**
 * Asks ops-app how a batch is doing. An error status is a RestClientResponseException with the answer's body; its
 * message has only the status. No answer, or one that can't be read, is a TryAgainException.
 */
@Component
public class OperationsClient {

    /** ops-app answered, but gave no access token. */
    public static final class NoTokenException extends TryAgainException {

        private final int status;

        NoTokenException(int status) {
            super("Could not get an access token: HTTP " + status);
            this.status = status;
        }

        public int status() {
            return status;
        }
    }

    private final RestClient http;
    private final OperationsAppProperties operations;
    private final ObjectMapper json;

    public OperationsClient(RestClient http, OperationsAppProperties operations, ObjectMapper json) {
        this.http = http;
        this.operations = operations;
        this.json = json;
    }

    public String token(String tenant) {
        String form = "grant_type=password&username=" + URLEncoder.encode(operations.username(), UTF_8) + "&password="
                + URLEncoder.encode(operations.password(), UTF_8);
        return ask("a token", tenant,
                http.post().uri(URI.create(operations.authUrl()))
                        .headers(headers -> headers.setBasicAuth(operations.clientId(), operations.clientSecret(), UTF_8))
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED).body(form.getBytes(UTF_8)),
                (request, answer) -> {
                    int status = answer.getStatusCode().value();
                    String token = status == 200 ? json.readTree(answer.getBody()).path("access_token").asText(null) : null;
                    if (!StringUtils.hasText(token)) {
                        throw new NoTokenException(status);
                    }
                    return token;
                });
    }

    /** Null while ops-app doesn't have the batch. */
    public BatchDTO summary(String tenant, String batchId) {
        return batch(tenant, batchId, operations.batchSummaryUrl() + "?batchId={id}");
    }

    /** Null while ops-app doesn't have the batch. */
    public BatchDTO aggregate(String tenant, String batchId) {
        return batch(tenant, batchId, operations.batchAggregateUrl() + "{id}");
    }

    private BatchDTO batch(String tenant, String batchId, String address) {
        String token = token(tenant);
        return ask("batch " + batchId, tenant, http.get().uri(address, batchId).headers(headers -> headers.setBearerAuth(token)),
                (request, answer) -> {
                    int status = answer.getStatusCode().value();
                    if (status == 404) {
                        return null;
                    }
                    if (status != 200) {
                        throw new RestClientResponseException("HTTP " + status, answer.getStatusCode(), answer.getStatusText(),
                                answer.getHeaders(), answer.getBody().readAllBytes(), UTF_8);
                    }
                    BatchDTO batch = json.readValue(answer.getBody(), BatchDTO.class);
                    if (batch == null) {
                        throw new TryAgainException("ops-app's answer about batch " + batchId + " is null");
                    }
                    return batch;
                });
    }

    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // its text can quote the answer
    private static <T> T ask(String about, String tenant, RequestHeadersSpec<?> request, ExchangeFunction<T> read) {
        try {
            return request.accept(MediaType.APPLICATION_JSON).header(HEADER_PLATFORM_TENANT_ID, tenant)
                    .header("X-Date", Instant.now().toString()).exchange(read);
        } catch (ResourceAccessException e) {
            throw new TryAgainException("ops-app gave no readable answer about " + about + ": " + e.getCause().getClass().getSimpleName());
        }
    }
}
