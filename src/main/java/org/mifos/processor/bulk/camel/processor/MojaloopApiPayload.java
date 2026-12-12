package org.mifos.processor.bulk.camel.processor;

import static org.mifos.processor.bulk.camel.config.CamelProperties.HANDED_OFF;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST_ELEMENT;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.function.Function;
import org.apache.camel.Exchange;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.Extension;
import org.mifos.connector.common.mojaloop.dto.ExtensionList;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Utils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class MojaloopApiPayload implements Function<Exchange, String> {

    /**
     * The extension that names a handed-off row's own payment mode (PHEE-486). connector-ams-mifosx's on-us worker
     * reads it, and pays a CLOSEDLOOP row on-us only: never through the switch.
     */
    public static final String PAYMENT_MODE_EXTENSION = "paymentMode";

    @Autowired
    ObjectMapper objectMapper;

    @Override
    public String apply(Exchange exchange) {
        Transaction transaction = exchange.getProperty(TRANSACTION_LIST_ELEMENT, Transaction.class);
        TransactionChannelRequestDTO inboundTransferPayload = Utils.convertTxnToInboundTransferPayload(transaction);
        if (Boolean.TRUE.equals(exchange.getProperty(HANDED_OFF, Boolean.class)) && transaction.getPaymentMode() != null) {
            ExtensionList extensions = new ExtensionList();
            extensions.setExtension(List.of(new Extension(PAYMENT_MODE_EXTENSION, transaction.getPaymentMode())));
            inboundTransferPayload.setExtensionList(extensions);
        }
        try {
            return objectMapper.writeValueAsString(inboundTransferPayload);
        } catch (JsonProcessingException e) {
            throw new DTOJsonConversionException(MojaloopApiPayload.class, "Unable to convert MojaloopPayload to JSON", e);
        }
    }
}
