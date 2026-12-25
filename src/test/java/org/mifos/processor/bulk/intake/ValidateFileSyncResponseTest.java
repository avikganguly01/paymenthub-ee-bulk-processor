package org.mifos.processor.bulk.intake;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mifos.processor.bulk.properties.CsvProperties;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.springframework.test.util.ReflectionTestUtils;

/** What POST /batchtransactions answers for a file's currencies and rows (PHEE-529). */
class ValidateFileSyncResponseTest {

    private static final String HEADER = "id,request_id,payment_mode,payee_identifier_type,payee_identifier,amount,currency,note\n";

    @TempDir
    Path dir;

    @Test
    void aMixedCurrencyFileAnswers400() throws Exception {
        CamelApiResponse response = validate(
                HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,x\n1,r1,closedloop,MSISDN,0495822413,5,KES,y\n");

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getBody()).contains("Mixed currencies").contains("KES, USD");
    }

    /** A row that doesn't parse used to fail later, unhandled, and the caller got 200 with an empty body. */
    @Test
    void aRowThatDoesntParseAnswers400() throws Exception {
        CamelApiResponse response = validate(HEADER + "0,r0,closedloop,MSISDN,0495822412,10,USD,rent, May\n");

        assertThat(response.getStatus()).isEqualTo(400);
        assertThat(response.getBody()).contains("Invalid file structure").contains("Line 2");
    }

    @Test
    void aGoodFileAnswers200() throws Exception {
        CamelApiResponse response = validate(HEADER + "0,r0,closedloop,MSISDN,0495822412,10.50,USD,x\n");

        assertThat(response.getStatus()).isEqualTo(200);
    }

    private CamelApiResponse validate(String content) throws Exception {
        Path path = dir.resolve("batch.csv");
        Files.writeString(path, content);
        BatchIntake intake = new BatchIntake();
        ReflectionTestUtils.setField(intake, "csv", new CsvProperties(List.of(HEADER.strip().split(",")), 1_000_000));
        return intake.validateFileSyncResponse(path.toFile());
    }
}
