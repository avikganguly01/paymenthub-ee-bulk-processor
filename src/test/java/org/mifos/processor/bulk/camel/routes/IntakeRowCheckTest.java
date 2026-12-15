package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.camel.config.CamelProperties.LOCAL_FILE_PATH;

import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.mifos.processor.bulk.properties.RowValidationProperties;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.springframework.test.util.ReflectionTestUtils;

/** The intake takes rows that fail the checks out of the file before anything sums the amounts (PHEE-490). */
class IntakeRowCheckTest {

    private static final String HEADER = "id,request_id,payment_mode,payer_identifier_type,payer_identifier,payee_identifier_type,"
            + "payee_identifier,amount,currency,note\n";

    private static ProcessorStartRoute route(boolean enabled) {
        ProcessorStartRoute route = new ProcessorStartRoute();
        PaymentModeMapping closedloop = new PaymentModeMapping();
        closedloop.setId("CLOSEDLOOP");
        PaymentModeConfiguration modes = new PaymentModeConfiguration();
        modes.setMappings(List.of(closedloop));
        ReflectionTestUtils.setField(route, "paymentModeConfiguration", modes);
        ReflectionTestUtils.setField(route, "csvMapper", new CsvMapper());
        ReflectionTestUtils.setField(route, "rowValidation", new RowValidationProperties(enabled, Map.of()));
        return route;
    }

    private static Exchange exchange(Path file) {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty(LOCAL_FILE_PATH, file.toString());
        return exchange;
    }

    @Test
    void badRowsLeaveTheFileAndAreKept(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("batch.csv");
        Files.writeString(file,
                HEADER + "0,r0,CLOSEDLOOP,MSISDN,0413509790,MSISDN,0423810477,10,USD,ok\n"
                        + "1,r1,CLOSEDLOOP,MSISDN,0413509790,MSISDN,0423810478,ten,USD,bad amount\n"
                        + "2,r2,CLOSEDLOOP,MSISDN,0413509790,MSISDN,0423810476,16,USD,ok\n");
        Exchange exchange = exchange(file);

        route(true).checkRows(exchange);

        List<String> lines = Files.readAllLines(file);
        assertThat(lines).hasSize(3);
        assertThat(lines.get(1)).contains("r0");
        assertThat(lines.get(2)).contains("r2");
        @SuppressWarnings("unchecked")
        List<RejectedPayee> rejected = exchange.getProperty(ProcessorStartRoute.INTAKE_REJECTED, List.class);
        assertThat(rejected).extracting(RejectedPayee::instructionID, RejectedPayee::reasonCode)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("r1", "AM12"));
    }

    @Test
    void aFileWithNoBadRowsIsLeftAsItIs(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("batch.csv");
        String content = HEADER + "0,r0,CLOSEDLOOP,MSISDN,0413509790,MSISDN,0423810477,10,USD,ok\n";
        Files.writeString(file, content);
        Exchange exchange = exchange(file);

        route(true).checkRows(exchange);

        assertThat(Files.readString(file)).isEqualTo(content);
        assertThat(exchange.getProperty(ProcessorStartRoute.INTAKE_REJECTED)).isNull();
    }

    /** A file none of whose rows passes is answered 400 at once, not started as a batch with nothing to pay. */
    @Test
    void aFileWithNoGoodRowSaysWhy(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("batch.csv");
        Files.writeString(file, HEADER + "0,r0,CLOSEDLOOP,MSISDN,0413509790,MSISDN,0423810477,ten,USD,bad\n"
                + "1,r1,CLOSEDLOOP,MSISDN,0413509790,MSISDN,0423810478,5,XYZ,bad\n");

        assertThat(route(true).allRowsRejected(file.toString())).isEqualTo(
                "Every row failed the checks: r0 AM12 (Amount 'ten' is not a decimal number); r1 AM11 (Currency 'XYZ' is not an ISO 4217 code);");
        assertThat(route(false).allRowsRejected(file.toString())).isNull();
    }

    @Test
    void aFileWithOneGoodRowIsNotRefused(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("batch.csv");
        Files.writeString(file, HEADER + "0,r0,CLOSEDLOOP,MSISDN,0413509790,MSISDN,0423810477,ten,USD,bad\n"
                + "1,r1,CLOSEDLOOP,MSISDN,0413509790,MSISDN,0423810478,5,USD,ok\n");

        assertThat(route(true).allRowsRejected(file.toString())).isNull();
    }

    @Test
    void switchedOffNothingIsChecked(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("batch.csv");
        String content = HEADER + "0,r0,CARRIER_PIGEON,MSISDN,0413509790,MSISDN,0423810477,ten,XYZ,bad\n";
        Files.writeString(file, content);
        Exchange exchange = exchange(file);

        route(false).checkRows(exchange);

        assertThat(Files.readString(file)).isEqualTo(content);
        assertThat(exchange.getProperty(ProcessorStartRoute.INTAKE_REJECTED)).isNull();
    }
}
