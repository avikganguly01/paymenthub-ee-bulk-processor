package org.mifos.processor.bulk.validation;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_PLATFORM_TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_PROGRAM_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_REGISTERING_INSTITUTE_ID;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.net.InetAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.mifos.processor.bulk.closedloop.BankAccounts;
import org.mifos.processor.bulk.closedloop.ClosedLoopBanks;
import org.mifos.processor.bulk.config.BudgetAccountConfig;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.mifos.processor.bulk.config.Program;
import org.mifos.processor.bulk.config.RegisteringInstitutionConfig;
import org.mifos.processor.bulk.format.RestRequestConvertor;
import org.mifos.processor.bulk.properties.CallbackProperties;
import org.mifos.processor.bulk.properties.RowValidationProperties;
import org.mifos.processor.bulk.schema.BatchRequestDTO;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.utility.CallbackUrls;
import org.mifos.processor.bulk.utility.Tenants;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.multipart.MultipartHttpServletRequest;

/**
 * {@code POST /batchtransactions/validation}: GovStack's Prepayment_Validation (Payments BB §9.1.2, PHEE-491). The spec
 * has no API file for it, so it takes what {@code POST /batchtransactions} takes, so the instructions a source
 * validates are the ones it then pays: the same headers and the same CSV (multipart {@code data}) or JSON rows. It
 * starts no batch and pays nothing.
 * <ul>
 * <li>With {@code X-CallbackURL}: 202, then the result is posted there (as the spec's other bulk calls answer).</li>
 * <li>Without: 200 with the result.</li>
 * </ul>
 * The result is {@link PrepaymentValidation.Result}: the failed instructions with their reasons, and counts.
 */
@Slf4j
@RestController
public class PrepaymentValidationController {

    @Autowired
    private Tenants tenants;
    @Autowired
    private PaymentModeConfiguration paymentModes;
    @Autowired(required = false)
    private RowValidationProperties rowValidation;
    @Autowired
    private BudgetAccountConfig budgetAccounts;
    @Autowired
    private ClosedLoopBanks closedLoopBanks;
    @Autowired
    private BankAccounts bankAccounts;
    @Autowired
    private PayeeDirectory payeeDirectory;
    @Autowired
    private RestRequestConvertor restRequestConvertor;
    @Autowired
    private CsvMapper csvMapper;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private CallbackProperties callbackProperties;

    private final RestClient http;

    public PrepaymentValidationController(RestClient http) {
        this.http = http;
    }

    @PostMapping(value = "/batchtransactions/validation", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Object> validate(HttpServletRequest request,
            @RequestHeader(value = HEADER_CLIENT_CORRELATION_ID, required = false) String correlationId,
            @RequestHeader(value = HEADER_PLATFORM_TENANT_ID, required = false) String tenant,
            @RequestHeader(value = HEADER_REGISTERING_INSTITUTE_ID, required = false) String registeringInstitutionId,
            @RequestHeader(value = HEADER_PROGRAM_ID, required = false) String programId,
            @RequestHeader(value = CALLBACK, required = false) String callbackUrl) throws IOException {
        if (!tenants.isConfigured(tenant)) {
            return badRequest("Missing or unknown " + HEADER_PLATFORM_TENANT_ID);
        }
        if (blank(correlationId)) {
            return badRequest(HEADER_CLIENT_CORRELATION_ID + " is required");
        }
        Program programme = null;
        if (!blank(programId)) {
            RegisteringInstitutionConfig institution = blank(registeringInstitutionId) ? null
                    : budgetAccounts.getByRegisteringInstituteId(registeringInstitutionId);
            programme = institution == null ? null : institution.getByProgramId(programId);
            if (programme == null) {
                // paying would ignore it and pay from each row's own payer: say so before anything is paid
                return badRequest("No programme " + programId + " for registering institution " + registeringInstitutionId);
            }
        }
        if (!blank(callbackUrl)) {
            try {
                checked(callbackUrl);
            } catch (IllegalArgumentException e) {
                return badRequest("Invalid " + CALLBACK + ": " + e.getMessage());
            }
        }
        List<Transaction> rows;
        try {
            rows = rowsOf(request);
        } catch (IOException | RuntimeException e) {
            return badRequest("The instructions can't be read: " + e.getMessage());
        }
        if (rows.isEmpty()) {
            return badRequest("No payment instructions");
        }

        PrepaymentValidation.Setup setup = new PrepaymentValidation.Setup(tenant, registeringInstitutionId, programme,
                mode -> paymentModes.getByMode(mode) != null,
                rowValidation == null || rowValidation.payeeIdentifierTypes() == null ? Map.of() : rowValidation.payeeIdentifierTypes(),
                mode -> {
                    PaymentModeMapping mapping = paymentModes.getByMode(mode);
                    return mapping == null ? null : mapping.getDebulkingDfspid();
                }, tenants, payeeDirectory, bankAccounts, closedLoopBanks.isChecksEnabled());

        if (blank(callbackUrl)) {
            return ResponseEntity.ok(PrepaymentValidation.validate(correlationId, rows, setup));
        }
        List<Transaction> instructions = rows;
        Thread.ofVirtual().name("prepayment-validation-" + correlationId).start(() -> {
            try {
                send(callbackUrl, PrepaymentValidation.validate(correlationId, instructions, setup));
            } catch (RuntimeException e) {
                log.error("Prepayment validation {} failed; no result was sent", correlationId, e);
            }
        });
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(Map.of("clientCorrelationId", correlationId, "status", "ACCEPTED"));
    }

    private List<Transaction> rowsOf(HttpServletRequest request) throws IOException {
        if (request instanceof MultipartHttpServletRequest multipart) {
            MultipartFile file = multipart.getFile("data");
            if (file == null || file.isEmpty()) {
                throw new IOException("no file in the data part");
            }
            try (InputStream in = file.getInputStream(); Reader reader = new InputStreamReader(in, StandardCharsets.UTF_8)) {
                return readCsv(reader);
            }
        }
        List<BatchRequestDTO> json = objectMapper.readValue(request.getInputStream(), new TypeReference<>() {});
        return restRequestConvertor.convertListFrom(json);
    }

    private List<Transaction> readCsv(Reader reader) throws IOException {
        List<Transaction> rows = new ArrayList<>();
        try (MappingIterator<Transaction> values = csvMapper.readerWithSchemaFor(Transaction.class)
                .with(CsvSchema.emptySchema().withHeader()).readValues(reader)) {
            while (values.hasNext()) {
                rows.add(values.next());
            }
        }
        return rows;
    }

    private URI checked(String callbackUrl) {
        URI target = CallbackUrls.check(callbackUrl, CallbackUrls.parseAllowedHosts(callbackProperties.allowedHosts()));
        if (callbackProperties.blockLocalAddresses()) {
            CallbackUrls.checkAddress(target, InetAddress::getAllByName);
        }
        return target;
    }

    private void send(String callbackUrl, PrepaymentValidation.Result result) {
        try {
            // checked again: what the host name stands for may have changed since the request was accepted
            URI target = checked(callbackUrl);
            // written with the service's mapper, which leaves nulls out
            HttpStatusCode status = http.post().uri(target).contentType(MediaType.APPLICATION_JSON)
                    .body(objectMapper.writeValueAsBytes(result)).exchange((request, answer) -> answer.getStatusCode());
            if (status.is2xxSuccessful()) {
                log.info("Prepayment validation {}: {} of {} instructions failed; result sent", result.clientCorrelationId(),
                        result.numberOfFailedCases(), result.numberOfInstructions());
            } else {
                log.warn("Prepayment validation {}: the result couldn't be delivered: HTTP {}", result.clientCorrelationId(),
                        status.value());
            }
        } catch (IOException | RuntimeException e) {
            log.warn("Prepayment validation {}: the result couldn't be delivered: {}", result.clientCorrelationId(),
                    e.getClass().getSimpleName());
        }
    }

    private ResponseEntity<Object> badRequest(String why) {
        return ResponseEntity.badRequest()
                .body(Map.of("errorInformation", "Invalid prepayment validation request", "errorDescription", why));
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }
}
