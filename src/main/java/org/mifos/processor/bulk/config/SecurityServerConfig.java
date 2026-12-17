package org.mifos.processor.bulk.config;

import jakarta.annotation.PostConstruct;
import org.mifos.processor.bulk.properties.SecurityServerProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;

@Configuration
public class SecurityServerConfig {

    public String host;

    public String baseUri;

    public String country;

    public String organisation;

    public String subscribingEndpoint;

    public String subscribingUrl;

    @PostConstruct
    public void setup() {
        subscribingUrl = host + baseUri + subscribingEndpoint;
        subscribingUrl = subscribingUrl.replace("{country}", country).replace("{orgs}", organisation);
    }

    /**
     * From {@link SecurityServerProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a
     * subclass's can't override it.
     */
    @Autowired
    void useSecurityServerPropertiesForSecurityServerConfig(SecurityServerProperties securityServer) {
        this.host = securityServer.host();
        this.baseUri = securityServer.baseuri();
        this.country = securityServer.country();
        this.organisation = securityServer.organisation();
        this.subscribingEndpoint = securityServer.endpoints().subs();
    }
}
