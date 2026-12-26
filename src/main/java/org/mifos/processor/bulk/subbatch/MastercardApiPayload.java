package org.mifos.processor.bulk.subbatch;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UncheckedIOException;
import java.util.function.BiFunction;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Utils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class MastercardApiPayload implements BiFunction<Transaction, Boolean, String> {

    @Autowired
    ObjectMapper objectMapper;

    @Override
    public String apply(Transaction transaction, Boolean handedOff) {
        TransactionChannelRequestDTO inboundTransferPayload = Utils.convertTxnToInboundTransferPayload(transaction);
        try {
            return objectMapper.writeValueAsString(inboundTransferPayload);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
