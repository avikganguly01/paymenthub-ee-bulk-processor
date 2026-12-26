package org.mifos.processor.bulk.lookup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.headerDoesNotExist;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mifos.connector.common.mojaloop.type.IdentifierType;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.mifos.processor.bulk.schema.BatchAccountLookupResponseDTO;
import org.mifos.processor.bulk.schema.BeneficiaryDTO;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

class AccountLookupsTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final RestClient.Builder http = RestClient.builder();
    private final MockRestServiceServer accountMapper = MockRestServiceServer.bindTo(http).build();
    private final Map<String, List<Transaction>> batches = new ConcurrentHashMap<>();
    private final BatchFiles files = mock(BatchFiles.class);
    private final AccountLookups lookups = new AccountLookups(http.build(), new IdentityAccountMapperProperties("http://account-mapper",
            "/beneficiary", "/accountLookupCallback", "/accountLookup", "/batchAccountLookupCallback", 3, Duration.ofSeconds(10)), files,
            JSON);

    @BeforeEach
    void theBucketHasTheBatches() {
        when(files.rows(any())).thenAnswer(call -> batches.getOrDefault(String.valueOf(call.<String>getArgument(0)), List.of()));
    }

    @Test
    void valuesAreEncodedSoTheyCantAddParameters() {
        assertThat(AccountLookups.query("1&a=b&x={{c}}", "00", "42"))
                .isEqualTo("payeeIdentity=1%26a%3Db%26x%3D%7B%7Bc%7D%7D&paymentModality=00&requestId=42");
        assertThat(AccountLookups.query("0495822412", "MSISDN", "7"))
                .isEqualTo("payeeIdentity=0495822412&paymentModality=MSISDN&requestId=7");
    }

    @ParameterizedTest
    @CsvSource({ "MSISDN, 01", "ACCOUNT_ID, 00", "IBAN, 00", "EMAIL,", "," })
    void anIdTypeHasTheSpecificationsModalityOrNone(IdentifierType type, String modality) {
        assertThat(AccountLookups.paymentModalityFor(type)).isEqualTo(modality);
    }

    /** account-mapper answers an ID type without a modality as not found, and the flow takes its failure path. */
    @ParameterizedTest
    @CsvSource({ "MSISDN, 0495822412, payeeIdentity=0495822412&paymentModality=01",
            "ACCOUNT_ID, 000000001, payeeIdentity=000000001&paymentModality=00",
            "EMAIL, payee@example.test, payeeIdentity=payee%40example.test&paymentModality=EMAIL" })
    void aPayeeIsLookedUpByItsModality(String type, String identifier, String query) throws Exception {
        accountMapper.expect(requestTo("http://account-mapper/beneficiary?" + query + "&requestId=7"))
                .andExpect(headerDoesNotExist("X-Registering-Institution-ID")).andRespond(withStatus(HttpStatus.ACCEPTED));

        lookups.ask(Map.of("isRtpRequest", false, "tenantId", "greenbank", "channelRequest", """
                {"payee": {"partyIdInfo": {"partyIdType": "%s", "partyIdentifier": "%s"}}}""".formatted(type, identifier)), 7);

        accountMapper.verify();
    }

    @Test
    void aBatchLookupThatIsRefusedFails() throws Exception {
        accountMapper.expect(requestTo("http://account-mapper/accountLookup")).andRespond(withStatus(HttpStatus.ACCEPTED));
        assertThat(lookups.askForBatch(Map.of(), 7)).containsEntry("partyLookupFailed", false).doesNotContainKey("errorCode");

        accountMapper.reset();
        accountMapper.expect(requestTo("http://account-mapper/accountLookup")).andRespond(withStatus(HttpStatus.BAD_REQUEST));
        assertThatThrownBy(() -> lookups.askForBatch(Map.of(), 7)).isInstanceOf(TryAgainException.class).hasMessageContaining("400");
    }

    @Test
    void aBatchLookupThatCouldNotStartSaysWhy() {
        assertThat(lookups.batchNotAsked(Map.of("errorInformation", "account-mapper answered 503"), 7))
                .containsEntry("partyLookupFailed", true).containsEntry("errorCode", "BATCH_ACCOUNT_LOOKUP_FAILED")
                .containsEntry("errorDescription", "The batch account lookup could not be started: account-mapper answered 503");
    }

    /** PHEE-531: Integer.parseInt dropped "10.50" from the total while still counting the row. */
    @ParameterizedTest
    @CsvSource({ "3, 2, 7, 21", "2, 0, 10.50, 21.00" })
    void onlyApprovedPayeesCount(int approved, int unknown, String amount, String total) throws Exception {
        assertThat(applied(approved, unknown, amount)).containsEntry("totalApprovedCount", approved).containsEntry("totalApprovedAmount",
                total);
    }

    /** PHEE-458: overlapping callbacks for different batches published each other's totals. */
    @Test
    void concurrentCallbacksKeepTheirOwnTotals() {
        assertThat(IntStream.range(0, 500).parallel().mapToObj(i -> 1 + i % 50).filter(approved -> {
            try {
                return !Integer.valueOf(approved).equals(applied(approved, 1, "1").get("totalApprovedCount"));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        })).isEmpty();
    }

    @Test
    void anUnregisteredPayeeIsLeftOutAndRecorded_theOthersGoOn() throws Exception {
        assertThat(applied(1, 1, "10")).containsEntry("rejectedPayees",
                List.of(new RejectedPayee("r-1", "payee-1", "RJCT", "AC03", RejectedPayee.NOT_REGISTERED, "10", "USD")));

        verify(files).saveRows(eq("1-1-10"), any());
    }

    /** The answer for a batch of {@code approved + unknown} rows, each of {@code amount}. */
    private Map<String, Object> applied(int approved, int unknown, String amount) throws Exception {
        List<Transaction> rows = new ArrayList<>();
        List<BeneficiaryDTO> found = new ArrayList<>();
        for (int i = 0; i < approved + unknown; i++) {
            Transaction row = new Transaction();
            row.setRequestId("r-" + i);
            row.setPayeeIdentifier("payee-" + i);
            row.setAmount(amount);
            row.setCurrency("USD");
            rows.add(row);
            if (i < approved) {
                found.add(new BeneficiaryDTO("payee-" + i, "00", "account-" + i, "dfsp"));
            }
        }
        String file = approved + "-" + unknown + "-" + amount;
        batches.put(file, rows);
        return lookups.applyBatchAnswer(Map.of("filename", file, "batchAccountLookupCallback",
                JSON.writeValueAsString(new BatchAccountLookupResponseDTO("request", "institution", found))));
    }
}
