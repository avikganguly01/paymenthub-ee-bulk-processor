package org.mifos.processor.bulk.validation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import lombok.extern.slf4j.Slf4j;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * account-mapper's {@code GET /beneficiaries/{payeeIdentity}}, with {@code X-Registering-Institution-ID}: synchronous,
 * where its lookups answer by callback (PHEE-491). 404 is "not registered"; anything else that isn't a 200 is
 * "unavailable", so a misconfigured URL doesn't report every payee as unregistered.
 */
@Slf4j
@Component
public class AccountMapperPayeeDirectory implements PayeeDirectory {

    private final RestTemplate restTemplate;
    private final IdentityAccountMapperProperties accountMapper;
    private final ObjectMapper objectMapper;

    public AccountMapperPayeeDirectory(RestTemplateBuilder builder, IdentityAccountMapperProperties accountMapper,
            ObjectMapper objectMapper) {
        this.restTemplate = builder.setConnectTimeout(Duration.ofSeconds(5)).setReadTimeout(Duration.ofSeconds(10)).build();
        this.accountMapper = accountMapper;
        this.objectMapper = objectMapper;
    }

    @Override
    public Entry find(String registeringInstitutionId, String payeeFunctionalId) {
        String url = UriComponentsBuilder.fromHttpUrl(accountMapper.hostname()).path("/beneficiaries/{id}")
                .buildAndExpand(payeeFunctionalId).toUriString();
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Registering-Institution-ID", registeringInstitutionId);
        try {
            String body = restTemplate.exchange(url, HttpMethod.GET, new HttpEntity<>(headers), String.class).getBody();
            JsonNode entry = objectMapper.readTree(body == null ? "{}" : body);
            return new Entry(Entry.Outcome.FOUND, text(entry, "bankingInstitutionCode"), text(entry, "financialAddress"));
        } catch (HttpStatusCodeException e) {
            if (e.getStatusCode().value() == 404) {
                return Entry.NOT_REGISTERED;
            }
            log.warn("account-mapper answered {} for a payee lookup; the payee is reported as not checked", e.getStatusCode());
            return Entry.UNAVAILABLE;
        } catch (RestClientException | java.io.IOException e) {
            log.warn("account-mapper couldn't be asked about a payee: {}; the payee is reported as not checked", e.toString());
            return Entry.UNAVAILABLE;
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() || value.asText().isBlank() ? null : value.asText();
    }
}
