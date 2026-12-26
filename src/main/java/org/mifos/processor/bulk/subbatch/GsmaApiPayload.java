package org.mifos.processor.bulk.subbatch;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UncheckedIOException;
import java.util.function.BiFunction;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.Utils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class GsmaApiPayload implements BiFunction<Transaction, Boolean, String> {

    @Autowired
    ObjectMapper objectMapper;

    @Override
    public String apply(Transaction transaction, Boolean handedOff) {
        GSMATransaction gsmaTransaction = Utils.convertTxnToGSMA(transaction);
        try {
            return objectMapper.writeValueAsString(gsmaTransaction);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
