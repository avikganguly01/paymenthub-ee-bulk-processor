package org.mifos.processor.bulk.zeebe.worker;

import static org.mifos.processor.bulk.camel.config.CamelProperties.CACHED_TRANSACTION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HOST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYEE_IDENTITY;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYMENT_MODALITY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ACCOUNT_LOOKUP_RETRY_COUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INITIATOR_FSP_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.IS_RTP_REQUEST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ORIGIN_DATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TRANSACTION_ID;
import static org.mifos.processor.bulk.zeebe.worker.Worker.ACCOUNT_LOOKUP;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import java.util.Map;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.support.DefaultExchange;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.type.IdentifierType;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class AccountLookupWorker extends BaseWorker {

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private ProducerTemplate producerTemplate;
    @Autowired
    private CamelContext camelContext;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private IdentityAccountMapperProperties identityAccountMapperProperties;

    @Override
    public void setup() {
        logger.info("## generating " + ACCOUNT_LOOKUP + "zeebe worker");
        zeebeClient.newWorker().jobType(ACCOUNT_LOOKUP.getValue()).handler((client, job) -> {
            logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
            Map<String, Object> existingVariables = job.getVariablesAsMap();
            // names only: the values include payee identities; personal data stays out of the log (PHEE-515)
            logger.info("Variables: {}", existingVariables.keySet());
            existingVariables.put(ACCOUNT_LOOKUP_RETRY_COUNT, 1);
            existingVariables.put(CACHED_TRANSACTION_ID, job.getKey());

            boolean isTransactionRequest = (boolean) existingVariables.get(IS_RTP_REQUEST);
            String tenantId = (String) existingVariables.get(TENANT_ID);
            Object channelRequest = existingVariables.get(CHANNEL_REQUEST);
            TransactionChannelRequestDTO request = objectMapper.readValue((String) channelRequest, TransactionChannelRequestDTO.class);

            existingVariables.put(INITIATOR_FSP_ID, tenantId);
            PartyIdInfo requestedParty = isTransactionRequest ? request.getPayer().getPartyIdInfo() : request.getPayee().getPartyIdInfo();

            String payeeIdentity = requestedParty.getPartyIdentifier();
            String paymentModality = paymentModalityFor(requestedParty.getPartyIdType());
            if (paymentModality == null) {
                // account-mapper answers an unknown modality as "not found", which would look like an unregistered
                // payee
                logger.error("Job {}: no payment modality for party ID type {}", job.getKey(), requestedParty.getPartyIdType());
                client.newFailCommand(job.getKey()).retries(0)
                        .errorMessage("No payment modality for party ID type " + requestedParty.getPartyIdType()).send();
                return;
            }

            Exchange exchange = new DefaultExchange(camelContext);
            exchange.setProperty(HOST, identityAccountMapperProperties.hostname());
            exchange.setProperty(PAYEE_IDENTITY, payeeIdentity);
            exchange.setProperty(PAYMENT_MODALITY, paymentModality);
            exchange.setProperty(CALLBACK,
                    identityAccountMapperProperties.hostname() + identityAccountMapperProperties.accountLookupCallback());
            exchange.setProperty(TRANSACTION_ID, existingVariables.get(TRANSACTION_ID));
            exchange.setProperty("requestId", job.getKey());
            exchange.setProperty(CHANNEL_REQUEST, channelRequest);
            exchange.setProperty(ORIGIN_DATE, existingVariables.get(ORIGIN_DATE));
            exchange.setProperty(TENANT_ID, tenantId);
            exchange.setProperty(HEADER_REGISTERING_INSTITUTE_ID, existingVariables.get(HEADER_REGISTERING_INSTITUTE_ID));
            producerTemplate.send("direct:send-account-lookup", exchange);
            // no failure variable to report here: the flow waits for the lookup callback, so make the failure visible
            routeFailed(exchange, null);

            client.newCompleteCommand(job.getKey()).variables(existingVariables).send();
        }).name(String.valueOf(ACCOUNT_LOOKUP)).open();

    }

    /**
     * The GovStack payment modality code (spec 7.1.1: 00 bank account, 01 mobile money) for the party's ID type
     * (PHEE-484). The lookup sent the ID type itself, such as {@code MSISDN}, which isn't a modality.
     *
     * @return the code, or null when no modality corresponds to the ID type
     */
    static String paymentModalityFor(IdentifierType idType) {
        if (idType == null) {
            return null;
        }
        return switch (idType) {
            case ACCOUNT_ID, IBAN -> "00";
            case MSISDN -> "01";
            default -> null;
        };
    }
}
