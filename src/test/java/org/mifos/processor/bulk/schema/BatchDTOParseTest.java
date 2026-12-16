package org.mifos.processor.bulk.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import org.apache.camel.Exchange;
import org.apache.camel.component.jackson.JacksonDataFormat;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;

/**
 * PHEE-477: the bff's batch summary gained unknown / unknownAmount. BatchAggregateRoute unmarshals it with Camel's
 * Jackson data format, which fails on fields it doesn't know, so the aggregate job raised an incident on every batch.
 */
class BatchDTOParseTest {

    // GET /api/v1/batch/{id}?command=aggregate as the bff returned it on Gazelle, 2026-11-21
    private static final String SUMMARY = "{\"batchId\":\"aaae8974-7711-4b23-ba92-a9d08d19b9df\",\"requestId\":null,\"total\":4,"
            + "\"ongoing\":0,\"failed\":1,\"successful\":1,\"totalAmount\":52,\"successfulAmount\":10,\"pendingAmount\":0,"
            + "\"failedAmount\":16,\"unknown\":2,\"unknownAmount\":26,\"file\":\"http://minio/x.csv\",\"notes\":null,"
            + "\"createdAt\":\"Sat Nov 21 06:51:10 UTC 2026\",\"status\":\"UNKNOWN\",\"modes\":\"MOJALOOP\","
            + "\"purpose\":\"Unknown purpose\",\"failPercentage\":\"25.0\",\"successPercentage\":\"25.0\","
            + "\"registeringInstitutionId\":\"null\",\"payerFsp\":\"greenbank\",\"correlationId\":\"2251799814151588\"}";

    private static Object unmarshal(String json) throws Exception {
        try (DefaultCamelContext context = new DefaultCamelContext(); JacksonDataFormat format = new JacksonDataFormat(BatchDTO.class)) {
            format.setCamelContext(context);
            format.start();
            Exchange exchange = new DefaultExchange(context);
            return format.unmarshal(exchange, new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
        }
    }

    @Test
    void summaryWithUnknownCountsParses() throws Exception {
        BatchDTO batch = (BatchDTO) unmarshal(SUMMARY);

        assertEquals(4L, batch.getTotal());
        assertEquals(1L, batch.getSuccessful());
        assertEquals(2L, batch.getUnknown());
        assertEquals(0, new BigDecimal("26").compareTo(batch.getUnknownAmount()));
    }

    @Test
    void summaryFromABffWithoutUnknownCountsStillParses() throws Exception {
        BatchDTO batch = (BatchDTO) unmarshal(SUMMARY.replace("\"unknown\":2,\"unknownAmount\":26,", ""));

        assertEquals(4L, batch.getTotal());
        assertEquals(null, batch.getUnknown());
    }

    @Test
    void parsingStaysStrict() {
        // kept on purpose: a field the bff renames shows up here instead of as a null later
        assertThrows(Exception.class, () -> unmarshal(SUMMARY.replace("\"successful\":", "\"completed\":")));
    }
}
