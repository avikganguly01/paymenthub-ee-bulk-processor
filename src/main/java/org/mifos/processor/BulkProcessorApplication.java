package org.mifos.processor;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.camel.Processor;
import org.mifos.connector.common.interceptor.annotation.EnableJsonWebSignature;
import org.mifos.processor.bulk.api.ApiOriginFilter;
import org.mifos.processor.bulk.camel.config.HttpClientConfigurerTrustAllCACerts;
import org.mifos.processor.bulk.properties.ApplicationProperties;
import org.mifos.processor.bulk.properties.AwsProperties;
import org.mifos.processor.bulk.properties.AzureProperties;
import org.mifos.processor.bulk.properties.BatchAuthorizationProperties;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.properties.BpmnFlowsProperties;
import org.mifos.processor.bulk.properties.BulkProcessorProperties;
import org.mifos.processor.bulk.properties.CallbackProperties;
import org.mifos.processor.bulk.properties.CamelServerProperties;
import org.mifos.processor.bulk.properties.ChannelProperties;
import org.mifos.processor.bulk.properties.CsvProperties;
import org.mifos.processor.bulk.properties.GovStackClientProperties;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.mifos.processor.bulk.properties.KafkaProperties;
import org.mifos.processor.bulk.properties.MockPaymentSchemaProperties;
import org.mifos.processor.bulk.properties.OperationsAppProperties;
import org.mifos.processor.bulk.properties.PollingApiProperties;
import org.mifos.processor.bulk.properties.PubSubProperties;
import org.mifos.processor.bulk.properties.RowValidationProperties;
import org.mifos.processor.bulk.properties.SecurityServerProperties;
import org.mifos.processor.bulk.properties.ZeebeProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

@SpringBootApplication
@EnableJsonWebSignature
@EnableConfigurationProperties({ OperationsAppProperties.class, IdentityAccountMapperProperties.class, BatchFlowProperties.class,
        ApplicationProperties.class, AwsProperties.class, CallbackProperties.class, CsvProperties.class, PollingApiProperties.class,
        ZeebeProperties.class, AzureProperties.class, BatchAuthorizationProperties.class, BpmnFlowsProperties.class,
        BulkProcessorProperties.class, CamelServerProperties.class, ChannelProperties.class, GovStackClientProperties.class,
        KafkaProperties.class, MockPaymentSchemaProperties.class, PubSubProperties.class, SecurityServerProperties.class,
        RowValidationProperties.class })
public class BulkProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(BulkProcessorApplication.class, args);
    }

    /**
     * Marked primary because csvMapper() below returns a CsvMapper, which extends ObjectMapper: without this there are
     * two candidates for every @Autowired ObjectMapper and injection only resolves because all 19 injection points
     * happen to be named objectMapper and Spring falls back to matching by name.
     */
    @Bean
    @Primary
    public ObjectMapper objectMapper() {
        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        objectMapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        return objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL)
                .configure(DeserializationFeature.ACCEPT_SINGLE_VALUE_AS_ARRAY, true)
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    @Bean
    public Processor pojoToString(ObjectMapper objectMapper) {
        return exchange -> exchange.getIn().setBody(objectMapper.writeValueAsString(exchange.getIn().getBody()));
    }

    @Bean
    public CsvMapper csvMapper() {
        return new CsvMapper();
    }

    @Bean
    public HttpClientConfigurerTrustAllCACerts httpClientConfigurer() {
        return new HttpClientConfigurerTrustAllCACerts();
    }

    @Bean
    public FilterRegistrationBean<ApiOriginFilter> apiOriginFilter() {
        FilterRegistrationBean<ApiOriginFilter> registration = new FilterRegistrationBean<>();
        registration.setFilter(new ApiOriginFilter());
        registration.addUrlPatterns("/**");
        registration.setName("apiOriginFilter");
        registration.setOrder(Integer.MIN_VALUE + 1);
        return registration;
    }

}
