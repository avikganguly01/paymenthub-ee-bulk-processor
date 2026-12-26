package org.mifos.processor.bulk.subbatch;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID_HEADER;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETED_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FAILED_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FILE_NAME;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_PLATFORM_TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_PROGRAM_BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INIT_FAILURE_SUB_BATCHES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INIT_SUCCESS_SUB_BATCHES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ONGOING_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PROGRAM_BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REMAINING_SUB_BATCH;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.RESULT_FILE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.SUB_BATCHES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.SUB_BATCH_DETAILS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TOTAL_AMOUNT;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.config.ExternalApiPayloadConfig;
import org.mifos.processor.bulk.config.PaymentModeConfiguration;
import org.mifos.processor.bulk.config.PaymentModeMapping;
import org.mifos.processor.bulk.config.PaymentModeType;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.schema.SubBatchEntity;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.schema.TransactionResult;
import org.mifos.processor.bulk.utility.Amounts;
import org.mifos.processor.bulk.utility.Utils;
import org.mifos.processor.bulk.zeebe.ZeebeVariables;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import org.springframework.web.client.ResourceAccessException;

/**
 * Starts the payments of one sub-batch: sends each row to channel, or hands the sub-batch over ({@link HandOver}). The
 * workflow runs the step once for each sub-batch.
 *
 * A sub-batch that takes longer than the job's 10 minutes is given out a second time while the first run goes on. Both
 * runs send a row with the same ID and body, so channel starts its payment once.
 */
@Slf4j
@Service
public class SubBatches {

    /**
     * The mode whose request and endpoint pay a handed-off crediting batch's rows (PHEE-486): channel's transfer
     * request, which runs this tenant's payer flow. Each row keeps its own mode in the request's {@code paymentMode}
     * extension, so the flow pays a CLOSEDLOOP row on-us only.
     */
    private static final String HANDED_OFF_REQUEST_MODE = "MOJALOOP";

    private final BatchFiles files;
    private final PaymentModeConfiguration modes;
    private final ExternalApiPayloadConfig payloads;
    private final ChannelClient channel;
    private final HandOver handOver;
    private final ObjectMapper json;

    public SubBatches(BatchFiles files, PaymentModeConfiguration modes, ExternalApiPayloadConfig payloads, ChannelClient channel,
            HandOver handOver, ObjectMapper json) {
        this.files = files;
        this.modes = modes;
        this.payloads = payloads;
        this.channel = channel;
        this.handOver = handOver;
        this.json = json;
    }

    /**
     * Puts what the workflow has to know about the sub-batch into {@code learned} as soon as it is known, so that it
     * isn't lost when the last try fails.
     */
    public Map<String, Object> run(Map<String, Object> variables, Map<String, Object> learned) {
        List<String> subBatches = names(variables, SUB_BATCHES);
        if (subBatches.isEmpty()) {
            return Map.of(REMAINING_SUB_BATCH, 0, SUB_BATCHES, List.of(), INIT_SUCCESS_SUB_BATCHES, List.of(), INIT_FAILURE_SUB_BATCHES,
                    List.of());
        }
        String file = subBatches.get(0);
        String resultFile = "Result_" + file;
        List<Transaction> rows = files.rows(file);
        BigDecimal total = Amounts.sum(rows);
        learned.putAll(Map.of(FILE_NAME, file, RESULT_FILE, resultFile, TOTAL_AMOUNT, total, ONGOING_AMOUNT, total, FAILED_AMOUNT,
                BigDecimal.ZERO, COMPLETED_AMOUNT, BigDecimal.ZERO));

        PaymentModeMapping mode = requestMode(rows.get(0).getPaymentMode(), isHandedOff(variables));
        boolean sent;
        if (mode == null) {
            files.saveResults(resultFile, rows.stream().map(SubBatches::withoutPaymentMode).toList());
            sent = false;
        } else if (mode.getType() == PaymentModeType.BULK) {
            sent = handOver.start(variables, learned, rows, mode, subBatch(variables, file));
        } else {
            sent = send(variables, file, rows, mode);
        }
        learned.putAll(next(variables, sent));
        return learned;
    }

    /** Lists the current file as sent or failed and moves on to the next one. */
    public static Map<String, Object> next(Map<String, Object> variables, boolean sent) {
        List<String> left = names(variables, SUB_BATCHES);
        List<String> succeeded = names(variables, INIT_SUCCESS_SUB_BATCHES);
        List<String> failed = names(variables, INIT_FAILURE_SUB_BATCHES);
        (sent ? succeeded : failed).add(left.remove(0));
        return Map.of(REMAINING_SUB_BATCH, left.size(), SUB_BATCHES, left, INIT_SUCCESS_SUB_BATCHES, succeeded, INIT_FAILURE_SUB_BATCHES,
                failed);
    }

    private static List<String> names(Map<String, Object> variables, String list) {
        return variables.get(list) instanceof List<?> names
                ? names.stream().filter(Objects::nonNull).map(Object::toString).collect(Collectors.toCollection(ArrayList::new))
                : new ArrayList<>();
    }

    /** The mode whose request and endpoint the rows are sent with. Null if there is none. */
    public PaymentModeMapping requestMode(String paymentMode, boolean handedOff) {
        PaymentModeMapping mode = modes.getByMode(paymentMode);
        if (mode == null || mode.getType() != PaymentModeType.BULK || !HandOver.isOnUsOnly(paymentMode) || !handedOff) {
            return mode;
        }
        // a crediting batch handed to this tenant to pay (PHEE-486): its rows are paid here, each through this tenant's
        // payer flow, never handed off again
        PaymentModeMapping request = modes.getByMode(HANDED_OFF_REQUEST_MODE);
        if (request == null || request.getType() != PaymentModeType.PAYMENT) {
            log.error("Can't pay a handed-off {} batch: payment mode {} isn't configured as a PAYMENT mode", paymentMode,
                    HANDED_OFF_REQUEST_MODE);
            return null;
        }
        return request;
    }

    /** True for a crediting batch handed to this tenant to pay: its intake carried {@code X-Program-Batch-ID}. */
    static boolean isHandedOff(Map<String, Object> variables) {
        return variables.get(PROGRAM_BATCH_ID) != null && !variables.get(PROGRAM_BATCH_ID).toString().isBlank();
    }

    /** False if a row was refused. If it is unclear whether channel took one, all rows are sent before this fails. */
    @SuppressWarnings("checkstyle:AvoidHidingCauseException") // the text names it
    private boolean send(Map<String, Object> variables, String file, List<Transaction> rows, PaymentModeMapping mode) {
        boolean handedOff = isHandedOff(variables);
        BiFunction<Transaction, Boolean, String> payload = payloads.getApiPayloadSetter(mode.getId());
        SubBatchEntity subBatch = subBatch(variables, file);
        String tenant = (String) variables.get(TENANT_ID);
        Set<String> ids = new HashSet<>();
        int refused = 0;
        int unclear = 0;
        for (int i = 0; i < rows.size(); i++) {
            Transaction row = rows.get(i);
            String id = requestId(file, i, row, handedOff);
            if (id == null || !ids.add(id.strip())) {
                // channel may take a second row with the ID for a repeat, and answer as it did for the first without
                // paying it
                log.warn("Row {} of {} isn't sent: its request ID is {}", i + 1, file,
                        id == null ? "missing, or no header can carry it" : "used by an earlier row");
                refused++;
                continue;
            }
            Map<String, String> headers = new HashMap<>();
            headers.put(HEADER_PLATFORM_TENANT_ID, tenant);
            // a handed-off crediting batch pays its bank's own customers (PHEE-486)
            headers.put(ZeebeVariables.HEADER_PAYEE_DFSP_ID, handedOff ? tenant : row.getPayeeDfspId());
            headers.put(BATCH_ID_HEADER, subBatch == null ? (String) variables.get(BATCH_ID) : subBatch.getSubBatchId());
            // channel can key a payment by it in place of the sub-batch: a hand-off started twice pays the same rows
            // in two crediting batches with their own sub-batch IDs (PHEE-486)
            headers.put(HEADER_PROGRAM_BATCH_ID, handedOff ? variables.get(PROGRAM_BATCH_ID).toString() : null);
            headers.put(HEADER_CLIENT_CORRELATION_ID, id);
            headers.values().removeIf(Objects::isNull);
            try {
                switch (channel.send(mode.getEndpoint(), headers, payload.apply(row, handedOff))) {
                    case REFUSED -> refused++;
                    case UNCLEAR -> unclear++;
                    case SENT -> {
                    }
                }
            } catch (ResourceAccessException e) {
                throw new TryAgainException("Channel can't be reached at row " + (i + 1) + " of " + rows.size() + " of " + file + ": "
                        + e.getCause().getClass().getSimpleName());
            }
        }
        log.info("Sub-batch {}: {} rows, {} refused, {} unclear", file, rows.size(), refused, unclear);
        if (unclear > 0) {
            throw new TryAgainException(unclear + " of " + rows.size() + " rows of " + file + " got no clear answer from channel");
        }
        return refused == 0;
    }

    /**
     * The same in every run: channel recognises a row by it, and would pay a row with a new one again. A handed-off row
     * without one gets none: a second hand-over of the same rows has other file names. Nor does a row whose ID has a
     * character that arrives in a header as a question mark, because it would be the same ID as another row's.
     */
    private static String requestId(String file, int index, Transaction row, boolean handedOff) {
        if (StringUtils.hasText(row.getRequestId())) {
            return row.getRequestId().chars().allMatch(c -> c <= 0xFF && !Character.isISOControl(c)) ? row.getRequestId() : null;
        }
        return handedOff ? null : file.replaceFirst("\\.csv$", "") + "-" + (index + 1);
    }

    /** Null for a batch that wasn't split. */
    private SubBatchEntity subBatch(Map<String, Object> variables, String file) {
        if (!(variables.get(SUB_BATCH_DETAILS) instanceof List<?> details)) {
            return null;
        }
        return json.convertValue(details, new TypeReference<List<SubBatchEntity>>() {}).stream()
                .filter(subBatch -> subBatch.getRequestFile() != null && subBatch.getRequestFile().contains(file)).findFirst().orElse(null);
    }

    private static TransactionResult withoutPaymentMode(Transaction row) {
        TransactionResult result = Utils.mapToResultDTO(row);
        result.setErrorCode("404");
        result.setErrorDescription("Payment mode not configured");
        result.setStatus("Failed");
        return result;
    }
}
