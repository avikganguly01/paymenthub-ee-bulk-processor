package org.mifos.processor.bulk.operations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.http.HttpStatus.NOT_FOUND;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.content;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.properties.OperationsAppProperties;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

class OperationsClientTest {

    private static final String SUMMARY = "http://bff/api/v1/batch?batchId=b-1";

    private final RestClient.Builder http = RestClient.builder();
    private final MockRestServiceServer bff = MockRestServiceServer.bindTo(http).build();
    private final OperationsClient operations = new OperationsClient(http.build(),
            new OperationsAppProperties("http://bff", "ops user", "p&ss=${sys.user.home}%", "client", "secret",
                    new OperationsAppProperties.Endpoints("/x", "/api/v1/batch", "/api/v1/batch/", "/oauth/token")),
            new ObjectMapper());

    @BeforeEach
    void theTokenIsAFormWithTheClientAsBasicAuth() {
        bff.expect(requestTo("http://bff/oauth/token")).andExpect(header("Authorization", "Basic Y2xpZW50OnNlY3JldA=="))
                .andExpect(header("Platform-TenantId", "greenbank"))
                .andExpect(content().string("grant_type=password&username=ops+user&password=p%26ss%3D%24%7Bsys.user.home%7D%25"))
                .andRespond(withSuccess("{\"access_token\": \"token-1\"}", APPLICATION_JSON));
    }

    @Test
    void theSummaryIsAskedForWithTheTenantAndABearerToken() {
        bff.expect(requestTo(SUMMARY)).andExpect(header("Platform-TenantId", "greenbank"))
                .andExpect(header("Authorization", "Bearer token-1")).andExpect(header("Accept", "application/json"))
                .andRespond(withSuccess("{\"total\":4,\"successful\":3}", APPLICATION_JSON));

        assertThat(operations.summary("greenbank", "b-1").getSuccessful()).isEqualTo(3);
        bff.verify();
    }

    @ParameterizedTest
    @ValueSource(strings = { "<BatchDTO/>", "null", "" })
    void aSummaryThatIsNotJsonFailsAndNamesTheBatch(String answer) {
        bff.expect(requestTo(SUMMARY)).andRespond(withSuccess(answer, APPLICATION_JSON));

        assertThatThrownBy(() -> operations.summary("greenbank", "b-1")).isInstanceOf(TryAgainException.class).hasMessageContaining("b-1")
                .hasMessageNotContaining("BatchDTO");
    }

    @Test
    void aBatchTheBffDoesNotHaveYetIsNullNotAFailure() {
        bff.expect(requestTo(SUMMARY)).andRespond(withStatus(NOT_FOUND));

        assertThat(operations.summary("greenbank", "b-1")).isNull();
    }
}
