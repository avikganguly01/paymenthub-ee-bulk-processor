package org.mifos.processor.bulk.subbatch;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.function.BiFunction;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.Extension;
import org.mifos.connector.common.mojaloop.dto.ExtensionList;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Utils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class MojaloopApiPayload implements BiFunction<Transaction, Boolean, String> {

    /**
     * The extension that names a handed-off row's own payment mode (PHEE-486). connector-ams-mifosx's on-us worker
     * reads it, and pays a CLOSEDLOOP row on-us only: never through the switch.
     */
    public static final String PAYMENT_MODE_EXTENSION = "paymentMode";

    @Autowired
    ObjectMapper objectMapper;

    @Override
    public String apply(Transaction transaction, Boolean handedOff) {
        TransactionChannelRequestDTO inboundTransferPayload = Utils.convertTxnToInboundTransferPayload(transaction);
        if (handedOff && transaction.getPaymentMode() != null) {
            ExtensionList extensions = new ExtensionList();
            extensions.setExtension(List.of(new Extension(PAYMENT_MODE_EXTENSION, transaction.getPaymentMode())));
            inboundTransferPayload.setExtensionList(extensions);
        }
        try {
            return objectMapper.writeValueAsString(inboundTransferPayload);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
