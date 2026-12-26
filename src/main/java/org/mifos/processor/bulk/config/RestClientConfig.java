package org.mifos.processor.bulk.config;

import org.mifos.connector.common.webclient.RestClients;
import org.mifos.processor.bulk.properties.TlsProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestClient;

/** The client for every call to another service. */
@Configuration
public class RestClientConfig {

    private static final Logger LOG = LoggerFactory.getLogger(RestClientConfig.class);

    @Bean
    RestClient restClient(TlsProperties tls) {
        if (tls.disableSsl()) {
            LOG.warn("camel.disable-ssl is on: outgoing HTTPS calls accept any certificate and hostname");
            return RestClients.builder(RestClients.trustAll(), false).build();
        }
        return RestClients.builder().build();
    }
}
