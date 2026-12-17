package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.camel.config.CamelProperties.LOCAL_FILE_PATH;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SUB_BATCH_DETAILS;
import static org.mifos.processor.bulk.camel.config.CamelProperties.ZEEBE_VARIABLE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TOTAL_AMOUNT;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mifos.processor.bulk.schema.SubBatchEntity;

/**
 * PHEE-531: generating a sub-batch's entity summed its amounts with Long.parseLong, so any sub-batch with an amount
 * such as 10.50 threw NumberFormatException and failed the whole batch at splitting.
 */
class SplittingRouteDecimalAmountTest {

    private static final String HEADER = "id,request_id,payment_mode,payer_identifier_type,payer_identifier,"
            + "payee_identifier_type,payee_identifier,amount,currency,note";

    @TempDir
    Path dir;

    private CamelContext camelContext;

    @BeforeEach
    void setUp() throws Exception {
        CsvMapper csvMapper = new CsvMapper();
        SplittingRoute splitting = new SplittingRoute();
        FileProcessingRoute fileProcessing = new FileProcessingRoute();
        for (BaseRouteBuilder route : List.of(splitting, fileProcessing)) {
            route.objectMapper = new ObjectMapper();
            inject(route, "csvMapper", csvMapper);
        }
        camelContext = new DefaultCamelContext();
        camelContext.addRoutes(splitting);
        camelContext.addRoutes(fileProcessing);
        camelContext.start();
    }

    @AfterEach
    void tearDown() {
        camelContext.stop();
    }

    @Test
    void aSubBatchWithDecimalAmountsGetsTheirExactTotal() throws Exception {
        Path file = dir.resolve("sub-batch-1.csv");
        Files.writeString(file, HEADER + "\n" + "0,r0,MOJALOOP,MSISDN,0423810475,MSISDN,0495822412,10.50,USD,a\n"
                + "1,r1,MOJALOOP,MSISDN,0423810475,MSISDN,0495822412,16.25,USD,b\n");

        Exchange exchange = new DefaultExchange(camelContext);
        exchange.setProperty(LOCAL_FILE_PATH, file.toString());
        exchange.setProperty(ZEEBE_VARIABLE, Map.of("batchId", "B1"));
        exchange.setProperty(SUB_BATCH_DETAILS, new ArrayList<SubBatchEntity>());
        camelContext.createProducerTemplate().send("direct:generate-sub-batch-entity", exchange);

        assertThat(exchange.getException()).isNull();
        @SuppressWarnings("unchecked")
        List<SubBatchEntity> subBatches = exchange.getProperty(SUB_BATCH_DETAILS, List.class);
        assertThat(subBatches).hasSize(1);
        assertThat(subBatches.get(0).getTotalAmount()).isEqualByComparingTo("26.75");
        assertThat(subBatches.get(0).getOngoingAmount()).isEqualByComparingTo("26.75");
        assertThat(exchange.getProperty(TOTAL_AMOUNT, BigDecimal.class)).isEqualByComparingTo("26.75");
    }

    private static void inject(Object target, String name, Object value) throws Exception {
        for (Class<?> c = target.getClass(); c != null; c = c.getSuperclass()) {
            try {
                Field field = c.getDeclaredField(name);
                field.setAccessible(true);
                field.set(target, value);
                return;
            } catch (NoSuchFieldException e) {
                // try the superclass
            }
        }
        throw new NoSuchFieldException(name);
    }
}
