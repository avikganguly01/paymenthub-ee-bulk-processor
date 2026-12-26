package org.mifos.processor.bulk.config;

import jakarta.annotation.PostConstruct;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BiFunction;
import lombok.Getter;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.subbatch.GsmaApiPayload;
import org.mifos.processor.bulk.subbatch.MastercardApiPayload;
import org.mifos.processor.bulk.subbatch.MojaloopApiPayload;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;

@Configuration
@Getter
public class ExternalApiPayloadConfig {

    private Map<String, BiFunction<Transaction, Boolean, String>> payloadMap = new HashMap<>();

    @Autowired
    GsmaApiPayload gsmaApiPayload;

    @Autowired
    MojaloopApiPayload mojaloopApiPayload;

    @Autowired
    MastercardApiPayload mastercardApiPayload;

    @Autowired
    PaymentModeConfiguration paymentModeConfiguration;

    @PostConstruct
    private void registerApiProcessor() {
        for (PaymentModeMapping paymentMode : paymentModeConfiguration.getMappings()) {
            if (paymentMode.getId().equalsIgnoreCase("gsma")) {
                payloadMap.put(paymentMode.getId(), gsmaApiPayload);
            } else if (paymentMode.getId().equalsIgnoreCase("mojaloop")) {
                payloadMap.put(paymentMode.getId(), mojaloopApiPayload);
            } else if (paymentMode.getId().equalsIgnoreCase("MASTERCARD_CBS")) {
                payloadMap.put(paymentMode.getId(), mastercardApiPayload);
            }
        }
    }

    public BiFunction<Transaction, Boolean, String> getApiPayloadSetter(String paymentMode) {
        PaymentModeMapping mapping = paymentModeConfiguration.getByMode(paymentMode);
        return payloadMap.get(mapping.getId());
    }

}
