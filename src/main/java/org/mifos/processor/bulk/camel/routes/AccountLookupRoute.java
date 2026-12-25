package org.mifos.processor.bulk.camel.routes;

import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.OVERRIDE_HEADER;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYEE_IDENTITY;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYMENT_MODALITY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import org.apache.camel.Exchange;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.mifos.processor.bulk.service.BatchAccountLookup;
import org.mifos.processor.bulk.service.FileProcessingRouteService;
import org.mifos.processor.bulk.service.FileRouteService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class AccountLookupRoute extends BaseRouteBuilder {

    @Autowired
    private IdentityAccountMapperProperties identityAccountMapperProperties;

    @Override
    public void configure() throws Exception {
        from("direct:send-account-lookup").id("account-lookup").process(exchange -> {
            String callbackUrl = exchange.getProperty(CALLBACK, String.class);
            String registeringInstitutionId = exchange.getProperty(HEADER_REGISTERING_INSTITUTE_ID, String.class);
            exchange.getIn().setHeader(CALLBACK, callbackUrl);
            exchange.getIn().setHeader(HEADER_REGISTERING_INSTITUTE_ID, registeringInstitutionId);
            // The values come from the transfer request (payeeIdentity is the payee's partyIdentifier). They were put
            // into
            // a toD endpoint URI as they were, so a value could add Camel endpoint options (proxyAuthHost=..., #bean
            // references) or {{property}} placeholders, which pulled configured secrets into the request. They go in an
            // encoded query string for a fixed endpoint now (PHEE-515).
            exchange.getIn().setHeader(Exchange.HTTP_QUERY, accountLookupQuery(exchange.getProperty(PAYEE_IDENTITY, String.class),
                    exchange.getProperty(PAYMENT_MODALITY, String.class), exchange.getProperty("requestId", String.class)));
        }).setHeader(Exchange.HTTP_METHOD, constant("GET"))
                .to(identityAccountMapperProperties.hostname() + identityAccountMapperProperties.accountLookup())
                .log("API Response: ${body}");

        from(RouteId.ACCOUNT_LOOKUP.getValue()).id(RouteId.ACCOUNT_LOOKUP.getValue()).log("Starting route " + RouteId.ACCOUNT_LOOKUP.name())
                .process(exchange -> exchange.setProperty(OVERRIDE_HEADER, true)).bean(FileRouteService.class, "downloadFile")
                .bean(FileProcessingRouteService.class, "getTxnArray").bean(BatchAccountLookup.class, "doBatchAccountLookup")
                .bean(FileProcessingRouteService.class, "updateFile").bean(FileRouteService.class, "uploadFile").process(exchange -> {
                    exchange.setProperty(PARTY_LOOKUP_FAILED, false);
                });

    }

    /** The account-lookup query string, each value URL-encoded. */
    static String accountLookupQuery(String payeeIdentity, String paymentModality, String requestId) {
        return PAYEE_IDENTITY + "=" + encode(payeeIdentity) + "&" + PAYMENT_MODALITY + "=" + encode(paymentModality) + "&requestId="
                + encode(requestId);
    }

    private static String encode(String value) {
        return value == null ? "" : URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}
