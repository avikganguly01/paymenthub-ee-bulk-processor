package org.mifos.processor.bulk.config;

import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.tomakehurst.wiremock.WireMockServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mifos.processor.bulk.properties.CamelServerProperties;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.web.client.ResourceAccessException;

/** camel.disable-ssl, against a server whose certificate nobody signed. */
@ExtendWith(OutputCaptureExtension.class)
class RestClientConfigTest {

    private final WireMockServer server = new WireMockServer(options().dynamicPort().dynamicHttpsPort());

    @BeforeEach
    void start() {
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop();
    }

    @Test
    void theCertificateIsCheckedByDefault(CapturedOutput log) {
        assertThatThrownBy(() -> status(false)).isInstanceOf(ResourceAccessException.class);
        assertThat(log).doesNotContain("camel.disable-ssl");
    }

    @Test
    void theSettingSwitchesTheCheckOffAndSaysSo(CapturedOutput log) {
        assertThat(status(true)).isEqualTo(404);
        assertThat(log).contains("camel.disable-ssl is on");
    }

    private int status(boolean disableSsl) {
        return new RestClientConfig().restClient(new CamelServerProperties(0, disableSsl)).get()
                .uri("https://localhost:" + server.httpsPort()).exchange((request, answer) -> answer.getStatusCode().value());
    }
}
