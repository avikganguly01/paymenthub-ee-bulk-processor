package org.mifos.processor.bulk.file.config;

import com.azure.storage.blob.BlobClientBuilder;
import org.mifos.processor.bulk.properties.AzureProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AzureStorageConfig {

    String connectionString;

    @Bean
    @ConditionalOnProperty(value = "cloud.azure.enabled", havingValue = "true")
    public BlobClientBuilder getClient() {
        BlobClientBuilder client = new BlobClientBuilder();
        client.connectionString(connectionString);
        return client;
    }

    /**
     * From {@link AzureProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a subclass's
     * can't override it.
     */
    @Autowired
    void useAzurePropertiesForAzureStorageConfig(AzureProperties azure) {
        this.connectionString = azure.connectionString();
    }
}
