package org.mifos.processor.bulk.zeebe;

import io.camunda.zeebe.client.ZeebeClient;
import java.time.Duration;
import org.mifos.processor.bulk.properties.ZeebeProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ZeebeClientConfiguration {

    private String zeebeBrokerContactpoint;

    private int zeebeClientMaxThreads;

    private int zeebeClientPollInterval;

    @Bean
    public ZeebeClient setup() {
        return ZeebeClient.newClientBuilder().gatewayAddress(zeebeBrokerContactpoint).usePlaintext()
                .defaultJobPollInterval(Duration.ofMillis(zeebeClientPollInterval)).defaultJobWorkerMaxJobsActive(2000)
                .numJobWorkerExecutionThreads(zeebeClientMaxThreads).build();
    }

    /**
     * From {@link ZeebeProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a subclass's
     * can't override it.
     */
    @Autowired
    void useZeebePropertiesForZeebeClientConfiguration(ZeebeProperties zeebe) {
        this.zeebeBrokerContactpoint = zeebe.broker().contactpoint();
        this.zeebeClientMaxThreads = zeebe.client().maxExecutionThreads();
        this.zeebeClientPollInterval = zeebe.client().pollInterval();
    }
}
