package org.mifos.processor.bulk.lookup;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.connector.common.worker.JobVariables.requiredAsText;
import static org.mifos.connector.common.worker.JobVariables.requiredText;
import static org.mifos.processor.bulk.camel.config.CamelProperties.CACHED_TRANSACTION_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.HEADER_REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYEE_PARTY_ID;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ACCOUNT_LOOKUP_RETRY_COUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_ATTEMPT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ACCOUNT_LOOKUP_RETRY_DELAY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_INFORMATION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INITIATOR_FSP_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.IS_RTP_REQUEST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ORIGIN_CHANNEL_REQUEST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_FSP_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_COUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.URLEncoder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.identityaccountmapper.dto.AccountMapperRequestDTO;
import org.mifos.connector.common.mojaloop.dto.Party;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.type.IdentifierType;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.camel.routes.InitSubBatchRoute;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.mifos.processor.bulk.schema.BatchAccountLookupResponseDTO;
import org.mifos.processor.bulk.schema.BeneficiaryDTO;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.schema.TransactionResult;
import org.mifos.processor.bulk.utility.Amounts;
import org.mifos.processor.bulk.utility.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClient.RequestHeadersSpec;

/**
 * Asks account-mapper for the payees' accounts and applies its answers, for one transfer and for a whole batch.
 * Account-mapper only takes the question. Its answer comes later, as a message with the request ID as its key.
 */
@Service
public class AccountLookups {

    /** account-mapper's errorCode for a lookup whose account check couldn't reach the AMS. */
    static final String ACCOUNT_VALIDATION_UNAVAILABLE = "ACCOUNT_VALIDATION_UNAVAILABLE";

    private static final Logger LOG = LoggerFactory.getLogger(AccountLookups.class);

    private final RestClient http;
    private final IdentityAccountMapperProperties mapper;
    private final BatchFiles files;
    private final ObjectMapper json;

    public AccountLookups(RestClient http, IdentityAccountMapperProperties mapper, BatchFiles files, ObjectMapper json) {
        this.http = http;
        this.mapper = mapper;
        this.files = files;
        this.json = json;
    }

    public Map<String, Object> ask(Map<String, Object> variables, long requestId) throws JsonProcessingException {
        boolean requestToPay = (boolean) variables.get(IS_RTP_REQUEST);
        String tenant = requiredText(variables, TENANT_ID);
        TransactionChannelRequestDTO request = json.readValue(requiredText(variables, CHANNEL_REQUEST), TransactionChannelRequestDTO.class);
        PartyIdInfo party = (requestToPay ? request.getPayer() : request.getPayee()).getPartyIdInfo();
        String modality = paymentModalityFor(party.getPartyIdType());
        // an ID type with no modality (EMAIL, PERSONAL_ID...) is sent as it is: account-mapper answers it "not
        // found" and the flow takes its failure path; an incident here would stop the payment for an operator
        String query = query(party.getPartyIdentifier(), modality != null ? modality : String.valueOf(party.getPartyIdType()),
                String.valueOf(requestId));

        send("account lookup", http.get().uri(URI.create(mapper.hostname() + mapper.accountLookup() + "?" + query)),
                mapper.accountLookupCallback(), (String) variables.get(HEADER_REGISTERING_INSTITUTE_ID));
        return Map.of(ACCOUNT_LOOKUP_RETRY_COUNT, 1, CACHED_TRANSACTION_ID, requestId, INITIATOR_FSP_ID, tenant);
    }

    /** Puts the payee that account-mapper found into channel's request. */
    public Map<String, Object> applyAnswer(Map<String, Object> variables) throws JsonProcessingException {
        String original = requiredText(variables, CHANNEL_REQUEST);
        TransactionChannelRequestDTO request = json.readValue(original, TransactionChannelRequestDTO.class);
        PartyIdInfo payee = new PartyIdInfo(request.getPayee().getPartyIdInfo().getPartyIdType(),
                requiredAsText(variables, PAYEE_PARTY_ID));
        payee.setFspId(requiredAsText(variables, PARTY_LOOKUP_FSP_ID));
        request.setPayee(new Party(payee));
        return Map.of(ORIGIN_CHANNEL_REQUEST, original, CHANNEL_REQUEST, json.writeValueAsString(request));
    }

    public Map<String, Object> askForBatch(Map<String, Object> variables, long requestId) throws JsonProcessingException {
        String file = (String) variables.get(FILE_NAME);
        String institution = (String) variables.get(REGISTERING_INSTITUTE_ID);
        List<Transaction> rows = files.rows(file);
        // so that the file has every column. Before the question, because the answer changes the file too
        files.saveRows(file, rows);

        List<org.mifos.connector.common.identityaccountmapper.dto.BeneficiaryDTO> payees = rows.stream()
                .map(row -> new org.mifos.connector.common.identityaccountmapper.dto.BeneficiaryDTO(row.getPayeeIdentifier(), "", "", ""))
                .toList();
        byte[] question = json.writeValueAsBytes(new AccountMapperRequestDTO(String.valueOf(requestId), institution, payees));
        send("batch account lookup", http.post().uri(URI.create(mapper.hostname() + mapper.batchAccountLookup()))
                .contentType(MediaType.APPLICATION_JSON).body(question), mapper.batchAccountLookupCallback(), institution);
        return askedForBatch(variables, requestId, false);
    }

    /**
     * The variables after the last try. The workflow then goes straight to "Party Lookup Failed" instead of waiting for
     * an answer that won't come (PHEE-511).
     */
    public Map<String, Object> batchNotAsked(Map<String, Object> variables, long requestId) {
        Map<String, Object> failed = askedForBatch(variables, requestId, true);
        failed.put(ERROR_CODE, "BATCH_ACCOUNT_LOOKUP_FAILED");
        failed.put(ERROR_DESCRIPTION, "The batch account lookup could not be started: " + variables.get(ERROR_INFORMATION));
        return failed;
    }

    /** With the attempt, so that a retry after ACCOUNT_VALIDATION_UNAVAILABLE knows which one failed (PHEE-505). */
    private static Map<String, Object> askedForBatch(Map<String, Object> variables, long requestId, boolean failed) {
        return new HashMap<>(Map.of(CACHED_TRANSACTION_ID, requestId, BATCH_ACCOUNT_LOOKUP_ATTEMPT,
                nextAttempt(variables.get(BATCH_ACCOUNT_LOOKUP_ATTEMPT)), PARTY_LOOKUP_FAILED, failed));
    }

    private void send(String what, RequestHeadersSpec<?> request, String callbackPath, String institution) {
        request.header(CALLBACK, mapper.hostname() + callbackPath).headers(headers -> {
            if (institution != null) {
                headers.set(HEADER_REGISTERING_INSTITUTE_ID, institution);
            }
        }).exchange((sent, answer) -> {
            if (!answer.getStatusCode().is2xxSuccessful()) {
                throw new TryAgainException("account-mapper answered " + answer.getStatusCode().value() + " to the " + what);
            }
            return null;
        });
    }

    /**
     * Leaves the payees without an account out of the batch, and gives the others their account and bank. A second run
     * finds a file without them, so it reads them back from the result file, which is therefore stored first.
     */
    public Map<String, Object> applyBatchAnswer(Map<String, Object> variables) throws JsonProcessingException {
        Map<String, Object> result = new HashMap<>(Map.of(PARTY_LOOKUP_FAILED, false, BATCH_ACCOUNT_LOOKUP_RETRY, false));
        String answer = (String) variables.get("batchAccountLookupCallback");
        String errorCode = errorCodeOf(json, answer);
        if (errorCode != null) {
            // the lookup failed as a whole: its empty list says nothing about the payees, so it isn't read as "none
            // found" (which reported every payee to the source as not found); retried or the batch fails (PHEE-505)
            recordLookupFailure(result, errorCode, variables.get(BATCH_ACCOUNT_LOOKUP_ATTEMPT), mapper.batchLookupMaxAttempts(),
                    mapper.batchLookupRetryDelay());
            return result;
        }
        BatchAccountLookupResponseDTO found = json.readValue(answer, BatchAccountLookupResponseDTO.class);
        if (found == null || found.getBeneficiaryDTOList() == null) {
            throw new TryAgainException("account-mapper's answer has no list of payees");
        }
        Map<String, BeneficiaryDTO> accounts = found.getBeneficiaryDTOList().stream()
                .collect(Collectors.toMap(BeneficiaryDTO::getPayeeIdentity, Function.identity(), (first, second) -> first));

        String file = (String) variables.get(FILE_NAME);
        List<Transaction> rows = files.rows(file);
        List<Transaction> approved = new ArrayList<>();
        List<Transaction> unknown = new ArrayList<>();
        for (Transaction row : rows) {
            BeneficiaryDTO account = accounts.get(row.getPayeeIdentifier());
            if (account == null) {
                unknown.add(row);
            } else {
                // not in payeeIdentifier: the party lookup still needs the phone number
                row.setAccountNumber(account.getFinancialAddress());
                row.setPayeeDfspId(account.getBankingInstitutionCode());
                approved.add(row);
            }
        }

        String resultFile = "Result_" + file;
        if (unknown.isEmpty() && files.exists(resultFile)) {
            unknown = files.rows(resultFile);
        } else {
            files.saveResults(resultFile, unknown.stream().map(AccountLookups::notFound).toList());
        }
        files.saveRows(file, approved);
        if (!unknown.isEmpty()) {
            LOG.info("Batch account lookup left out {} payees, {} are paid", unknown.size(), approved.size());
        }

        result.put("batchAccountLookup", true);
        result.put(PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_AMOUNT, Amounts.sum(approved).toPlainString());
        result.put(PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_COUNT, approved.size());
        // with the rows the intake checks left out, if any (PHEE-490)
        result.put(REJECTED_PAYEES, InitSubBatchRoute.withRejected(variables.get(REJECTED_PAYEES),
                unknown.stream().map(RejectedPayee::notRegistered).toList(), json));
        return result;
    }

    private static TransactionResult notFound(Transaction row) {
        TransactionResult result = Utils.mapToResultDTO(row);
        result.setPayeeIdentifier(row.getPayeeIdentifier());
        result.setCurrency(row.getCurrency());
        result.setErrorCode("404");
        result.setErrorDescription("Payee Identifier not found");
        result.setStatus("Failed");
        return result;
    }

    /**
     * The GovStack payment modality code (spec 7.1.1: 00 bank account, 01 mobile money) for the party's ID type
     * (PHEE-484), or null when no modality corresponds to it.
     */
    static String paymentModalityFor(IdentifierType idType) {
        if (idType == null) {
            return null;
        }
        return switch (idType) {
            case ACCOUNT_ID, IBAN -> "00";
            case MSISDN -> "01";
            default -> null;
        };
    }

    /** The values come from the transfer request, so each is URL-encoded. */
    static String query(String payeeIdentity, String paymentModality, String requestId) {
        return "payeeIdentity=" + encode(payeeIdentity) + "&paymentModality=" + encode(paymentModality) + "&requestId=" + encode(requestId);
    }

    private static String encode(String value) {
        return value == null ? "" : URLEncoder.encode(value, UTF_8);
    }

    /** The attempt this job makes: 1 the first time, one more than the last attempt on a retry. */
    static int nextAttempt(Object lastAttempt) {
        return lastAttempt instanceof Number number ? number.intValue() + 1 : 1;
    }

    /**
     * The callback's errorCode, set by account-mapper when the lookup failed as a whole, or null if it has none or
     * can't be read (applying the answer then fails).
     */
    static String errorCodeOf(ObjectMapper objectMapper, String batchAccountLookupCallback) {
        if (batchAccountLookupCallback == null) {
            return null;
        }
        // read from the tree, not the DTO: account-mapper writes requestID, which a strict mapper would refuse,
        // hiding the error
        try {
            JsonNode errorCode = objectMapper.readTree(batchAccountLookupCallback).get("errorCode");
            return errorCode == null || errorCode.isNull() ? null : errorCode.asText();
        } catch (JsonProcessingException e) {
            return null;
        }
    }

    /**
     * A lookup that failed as a whole. {@code ACCOUNT_VALIDATION_UNAVAILABLE} (the AMS couldn't be asked) is retried
     * until {@code maxAttempts} attempts have been made, each wait twice the one before; then, or for any other error,
     * the batch fails as {@code BATCH_ACCOUNT_LOOKUP_FAILED}, which the source is told as "the payees' accounts could
     * not be looked up". Nothing is paid and no payee is reported as not found.
     */
    static void recordLookupFailure(Map<String, Object> variables, String errorCode, Object attempt, int maxAttempts, Duration firstDelay) {
        int attempts = attempt instanceof Number number ? number.intValue() : 1;
        if (ACCOUNT_VALIDATION_UNAVAILABLE.equals(errorCode) && attempts < maxAttempts) {
            Duration delay = firstDelay.multipliedBy(1L << Math.min(attempts - 1, 20));
            LOG.warn("Batch account lookup attempt {} of {}: {}; trying again in {}", attempts, maxAttempts, errorCode, delay);
            variables.put(BATCH_ACCOUNT_LOOKUP_RETRY, true);
            variables.put(BATCH_ACCOUNT_LOOKUP_RETRY_DELAY, delay.toString());
            return;
        }
        LOG.error("Batch account lookup failed after {} attempt(s): {}", attempts, errorCode);
        variables.put(BATCH_ACCOUNT_LOOKUP_RETRY, false);
        variables.put(PARTY_LOOKUP_FAILED, true);
        variables.put(ERROR_CODE, "BATCH_ACCOUNT_LOOKUP_FAILED");
        variables.put(ERROR_DESCRIPTION,
                ACCOUNT_VALIDATION_UNAVAILABLE.equals(errorCode)
                        ? "The payees' accounts could not be checked: the account management system was unavailable for " + attempts
                                + " attempt(s)"
                        : "The batch account lookup failed: " + errorCode);
    }
}
