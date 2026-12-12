package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.impl.ZeebeObjectMapper;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.BatchDTO;
import org.mifos.processor.bulk.schema.BatchFigures;
import org.mifos.processor.bulk.schema.RejectedPayee;

/** A GovStack batch's status push follows BulkPaymentStatusUpdate.yml v1.0.3 (PHEE-492). */
class StatusPushTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final List<String> SPEC_FIELDS = List.of("requestId", "batchId", "TotalTransactions", "failed", "completed",
            "totalAmount", "completed_amount", "ongoing_amount", "failed_amount", "result_file", "resultGeneratedAt", "note");

    private static BatchDTO summary() {
        BatchDTO s = new BatchDTO();
        s.setTotal(4L);
        s.setSuccessful(3L);
        s.setFailed(1L);
        s.setTotalAmount(new BigDecimal("52.10"));
        s.setSuccessfulAmount(new BigDecimal("36.10"));
        s.setPendingAmount(BigDecimal.ZERO);
        s.setFailedAmount(new BigDecimal("16.00"));
        s.setFile("http://minio:9000/paymenthub-ee/result.csv");
        s.setResultGeneratedAt("2026-12-08T21:42:27Z");
        return s;
    }

    /** The figures as the send-callback job gets them back: stored through Zeebe's mapper, read as maps. */
    private static Object throughZeebe(Object value) {
        ZeebeObjectMapper zeebe = new ZeebeObjectMapper();
        return zeebe.fromJsonAsMap(zeebe.toJson(Map.of("v", MAPPER.convertValue(value, Map.class)))).get("v");
    }

    @Test
    void everySpecFieldFromTheBatchsFigures() throws Exception {
        JsonNode body = MAPPER.readTree(SendCallbackRoute.statusUpdateBody("corr-1", "batch-1", "The batch is complete",
                throughZeebe(BatchFigures.of(summary())), null, MAPPER));

        assertThat(body.fieldNames()).toIterable().containsExactlyElementsOf(SPEC_FIELDS);
        assertThat(body.get("requestId").asText()).isEqualTo("corr-1");
        assertThat(body.get("batchId").asText()).isEqualTo("batch-1");
        assertThat(body.get("TotalTransactions").asLong()).isEqualTo(4);
        assertThat(body.get("completed").asLong()).isEqualTo(3);
        assertThat(body.get("failed").asLong()).isEqualTo(1);
        assertThat(body.get("totalAmount").decimalValue()).isEqualByComparingTo("52.10");
        assertThat(body.get("completed_amount").decimalValue()).isEqualByComparingTo("36.10");
        assertThat(body.get("ongoing_amount").decimalValue()).isEqualByComparingTo("0");
        assertThat(body.get("failed_amount").decimalValue()).isEqualByComparingTo("16.00");
        assertThat(body.get("result_file").asText()).isEqualTo("http://minio:9000/paymenthub-ee/result.csv");
        assertThat(body.get("resultGeneratedAt").asText()).isEqualTo("2026-12-08T21:42:27Z");
        assertThat(body.get("note").asText()).isEqualTo("The batch is complete");
    }

    @Test
    void theSpecKeysAreWrittenAsNullWhenThereAreNoFigures() throws Exception {
        // a failed batch's push, or one sent before any aggregate read the summary
        JsonNode body = MAPPER.readTree(SendCallbackRoute.statusUpdateBody("corr-1", "batch-1", "The batch failed", null, null, MAPPER));

        assertThat(body.fieldNames()).toIterable().containsExactlyElementsOf(SPEC_FIELDS);
        assertThat(body.get("result_file").isNull()).isTrue();
        assertThat(body.get("TotalTransactions").isNull()).isTrue();
        assertThat(body.get("note").asText()).isEqualTo("The batch failed");
    }

    @Test
    void figuresThatDontReadAreLeftOutAndThePushStillGoes() throws Exception {
        JsonNode body = MAPPER
                .readTree(SendCallbackRoute.statusUpdateBody("corr-1", "batch-1", "note", Map.of("total", "not a number"), null, MAPPER));

        assertThat(body.get("TotalTransactions").isNull()).isTrue();
        assertThat(body.get("batchId").asText()).isEqualTo("batch-1");
    }

    @Test
    void theRejectedPayeesFollowTheSpecFields() throws Exception {
        RejectedPayee one = new RejectedPayee("r2", "0423999999", "RJCT", "AC03", RejectedPayee.NOT_REGISTERED, "10", "USD");
        JsonNode body = MAPPER.readTree(SendCallbackRoute.statusUpdateBody("corr-1", "batch-1", "note",
                throughZeebe(BatchFigures.of(summary())), List.of(MAPPER.convertValue(one, Map.class)), MAPPER));

        assertThat(body.get("numberOfFailedCases").asInt()).isEqualTo(1);
        assertThat(body.get("failedAccountLookups").get(0).get("instructionID").asText()).isEqualTo("r2");
    }

    @Test
    void anAmountKeepsItsExactValueThroughZeebe() throws Exception {
        BatchDTO s = summary();
        s.setTotalAmount(new BigDecimal("12345678901234.01"));
        JsonNode body = MAPPER.readTree(SendCallbackRoute.statusUpdateBody("c", "b", "n", throughZeebe(BatchFigures.of(s)), null, MAPPER));

        assertThat(body.get("totalAmount").decimalValue()).isEqualByComparingTo("12345678901234.01");
    }
}
