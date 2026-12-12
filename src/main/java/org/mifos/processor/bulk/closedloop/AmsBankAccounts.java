package org.mifos.processor.bulk.closedloop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * The banks' accounts through connector-ams-mifosx: {@code GET /ams/accounts/{type}/{id}/status} and {@code /balance},
 * with {@code Platform-TenantId} = the bank (PHEE-486).
 */
@Slf4j
@Component
public class AmsBankAccounts implements BankAccounts {

    private final RestTemplate restTemplate;

    private final ClosedLoopBanks banks;

    private final ObjectMapper objectMapper;

    public AmsBankAccounts(RestTemplateBuilder builder, ClosedLoopBanks banks, ObjectMapper objectMapper) {
        this.restTemplate = builder.setConnectTimeout(Duration.ofSeconds(5)).setReadTimeout(Duration.ofSeconds(20)).build();
        this.banks = banks;
        this.objectMapper = objectMapper;
    }

    @Override
    public AccountCheck status(String bank, String identifierType, String identifier) {
        try {
            JsonNode body = get(bank, identifierType, identifier, "status");
            return AccountCheck.of(body.path("accountStatus").asText(null), body.path("subStatus").asText(null));
        } catch (HttpStatusCodeException e) {
            // only connector-ams-mifosx's own "no account" answer: a 404 from a wrong URL or an ingress isn't one, and
            // rejecting every payee as having no account would hide the configuration mistake
            if (e.getStatusCode().value() == 404 && isNoAccountAnswer(e.getResponseBodyAsString())) {
                return AccountCheck.NOT_FOUND;
            }
            log.warn("Account check at {} failed with {}; the row goes ahead and is checked when it posts", bank, e.getStatusCode());
            return AccountCheck.UNAVAILABLE;
        } catch (RestClientException | java.io.IOException e) {
            log.warn("Account check at {} failed: {}; the row goes ahead and is checked when it posts", bank, e.toString());
            return AccountCheck.UNAVAILABLE;
        }
    }

    @Override
    public Optional<Balance> availableBalance(String bank, String identifierType, String identifier) {
        try {
            JsonNode body = get(bank, identifierType, identifier, "balance");
            String available = body.path("availableBalance").asText(null);
            String currency = body.path("currency").asText(null);
            return available == null || available.isBlank() ? Optional.empty()
                    : Optional.of(new Balance(new BigDecimal(available.trim()), currency == null || currency.isBlank() ? null : currency));
        } catch (RestClientException | java.io.IOException | NumberFormatException e) {
            log.warn("Balance of the programme account at {} couldn't be read: {}", bank, e.toString());
            return Optional.empty();
        }
    }

    /**
     * connector-ams-mifosx's answer for an identifier with no account: {@code {"errorDescription": "No account for
     * ..."}}.
     */
    boolean isNoAccountAnswer(String body) {
        try {
            return body != null && objectMapper.readTree(body).path("errorDescription").asText("").startsWith("No account for");
        } catch (java.io.IOException e) {
            return false;
        }
    }

    private JsonNode get(String bank, String identifierType, String identifier, String what) throws java.io.IOException {
        String url = UriComponentsBuilder.fromHttpUrl(banks.amsUrlOf(bank)).path("/ams/accounts/{type}/{id}/" + what)
                .buildAndExpand(identifierType, identifier).toUriString();
        HttpHeaders headers = new HttpHeaders();
        headers.set("Platform-TenantId", banks.tenantOf(bank));
        ResponseEntity<String> response = restTemplate.exchange(url, HttpMethod.GET, new HttpEntity<>(headers), String.class);
        return objectMapper.readTree(response.getBody() == null ? "{}" : response.getBody());
    }
}
