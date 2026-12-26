package org.mifos.processor.cucumber.stepdef;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.mifos.processor.bulk.config.ExternalApiPayloadConfig;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;

// this class is the base for all the cucumber step definitions
public class BaseStepDef {

    @Autowired
    ApplicationContext context;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    PaymentModeConfiguration paymentModeConfiguration;

    @Autowired
    ExternalApiPayloadConfig externalApiPayloadConfig;

    Logger logger = LoggerFactory.getLogger(this.getClass());

    protected static String tenant;
    protected static String paymentMode;
    protected static PaymentModeMapping paymentModeMapping;

}
