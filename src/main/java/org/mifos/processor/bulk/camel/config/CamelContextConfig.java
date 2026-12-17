package org.mifos.processor.bulk.camel.config;

import java.util.HashMap;
import org.apache.camel.CamelContext;
import org.apache.camel.component.http.HttpComponent;
import org.apache.camel.spi.RestConfiguration;
import org.apache.camel.spring.boot.CamelContextConfiguration;
import org.mifos.processor.bulk.properties.CamelServerProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class CamelContextConfig {

    private static final Logger logger = LoggerFactory.getLogger(CamelContextConfig.class);

    private int serverPort;

    private boolean disableSSL;

    @Autowired
    private HttpClientConfigurerTrustAllCACerts httpClientConfigurerTrustAllCACerts;

    @Bean
    CamelContextConfiguration contextConfiguration() {
        return new CamelContextConfiguration() {

            @Override
            public void beforeApplicationStart(CamelContext camelContext) {
                camelContext.setTracing(false);
                camelContext.setMessageHistory(false);
                camelContext.setStreamCaching(true);
                camelContext.disableJMX();

                if (disableSSL) {
                    // camel.disable-ssl turns certificate and hostname checking off for every https call
                    logger.warn("camel.disable-ssl is on: outgoing HTTPS calls accept any certificate and hostname");
                    HttpComponent httpComponent = camelContext.getComponent("https", HttpComponent.class);
                    httpComponent.setHttpClientConfigurer(httpClientConfigurerTrustAllCACerts);
                }

                RestConfiguration rest = new RestConfiguration();
                camelContext.setRestConfiguration(rest);
                rest.setComponent("undertow");
                rest.setProducerComponent("undertow");
                rest.setPort(serverPort);
                rest.setBindingMode(RestConfiguration.RestBindingMode.json);
                rest.setDataFormatProperties(new HashMap<>());
                rest.getDataFormatProperties().put("prettyPrint", "true");
                rest.setScheme("http");
            }

            @Override
            public void afterApplicationStart(CamelContext camelContext) {
                // empty
            }
        };
    }

    /**
     * From {@link CamelServerProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a
     * subclass's can't override it.
     */
    @Autowired
    void useCamelServerPropertiesForCamelContextConfig(CamelServerProperties camel) {
        this.serverPort = camel.serverPort();
        this.disableSSL = camel.disableSsl();
    }
}
