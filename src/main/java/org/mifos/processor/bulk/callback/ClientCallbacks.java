package org.mifos.processor.bulk.callback;

import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_FIGURES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.InetAddress;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.mifos.processor.bulk.properties.CallbackProperties;
import org.mifos.processor.bulk.schema.BatchCallbackDTO;
import org.mifos.processor.bulk.schema.BatchFigures;
import org.mifos.processor.bulk.schema.BulkPaymentStatusUpdate;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.utility.CallbackUrls;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.RestClient;

/** Tells the client how its batch is doing, at the address it gave. */
@Component
public class ClientCallbacks {

    private static final Logger LOG = LoggerFactory.getLogger(ClientCallbacks.class);

    // not the service's mapper, which leaves nulls out: the GovStack push has every field of its specification
    private static final ObjectMapper JSON = new ObjectMapper();

    /**
     * What became of a callback. status is 0 if there was no HTTP answer. problem is null if the client took it.
     * refused: the address can't be used, so nothing was sent and trying again can't help.
     */
    public record Result(int status, String problem, boolean refused) {

        public boolean delivered() {
            return problem == null;
        }
    }

    private final RestClient http;
    private final Set<String> allowedHosts;
    private final boolean blockLocalAddresses;

    public ClientCallbacks(RestClient http, CallbackProperties callback) {
        this.http = http;
        this.allowedHosts = CallbackUrls.parseAllowedHosts(callback.allowedHosts());
        this.blockLocalAddresses = callback.blockLocalAddresses();
    }

    /** Sends the message once, with what the variables say about the batch. */
    public Result send(Map<String, Object> variables, String message) throws JsonProcessingException {
        byte[] body = body(variables, message);
        URI target;
        try {
            // checked again here: a process started before the check existed, or by another route, may hold any value
            target = CallbackUrls.check((String) variables.get(CALLBACK), allowedHosts);
            if (blockLocalAddresses) {
                CallbackUrls.checkAddress(target, InetAddress::getAllByName);
            }
        } catch (IllegalArgumentException e) {
            return new Result(0, "Callback not sent: " + e.getMessage(), true);
        }
        try {
            return http.post().uri(target).contentType(MediaType.APPLICATION_JSON).body(body).exchange((request, answer) -> {
                int status = answer.getStatusCode().value();
                // the status only: the body would end up in the workflow's variables
                return new Result(status, answer.getStatusCode().is2xxSuccessful() ? null : "Callback answered HTTP " + status, false);
            });
        } catch (RuntimeException e) {
            LOG.warn("The callback of batch {} got no answer: {}", variables.get(BATCH_ID),
                    Objects.requireNonNullElse(e.getCause(), e).getClass().getSimpleName());
            return new Result(0, "Callback failed: no HTTP response", false);
        }
    }

    /** Whether the batch asked for no callback: no URL at all. A URL that can't be used is still a failure. */
    public static boolean noCallbackAsked(Object callbackUrl) {
        return callbackUrl == null || callbackUrl.toString().isBlank();
    }

    private static byte[] body(Map<String, Object> variables, String message) throws JsonProcessingException {
        String clientCorrelationId = (String) variables.get(CLIENT_CORRELATION_ID);
        String batchId = (String) variables.get(BATCH_ID);
        Object rejected = variables.get(REJECTED_PAYEES);
        boolean govStack = StringUtils.hasText((String) variables.get(REGISTERING_INSTITUTE_ID));
        return JSON.writeValueAsBytes(govStack ? statusUpdate(clientCorrelationId, batchId, message, variables.get(BATCH_FIGURES), rejected)
                : callback(clientCorrelationId, batchId, message, rejected));
    }

    /**
     * clientCorrelationId, batchId and message, plus numberOfFailedCases and failedAccountLookups when the account
     * lookup left payees out (PHEE-542).
     */
    static BatchCallbackDTO callback(String clientCorrelationId, String batchId, String message, Object rejectedPayees) {
        List<RejectedPayee> rejected = rejectedPayees(rejectedPayees);
        return new BatchCallbackDTO(clientCorrelationId, batchId, message, rejected.isEmpty() ? null : rejected.size(),
                rejected.isEmpty() ? null : rejected);
    }

    /**
     * A GovStack batch's push, from the batch's figures at its last aggregate (null figures when there are none, or
     * they don't read), with the message as the note (PHEE-492). requestId is the source's X-CorrelationID, which the
     * batch request carried.
     */
    static BulkPaymentStatusUpdate statusUpdate(String clientCorrelationId, String batchId, String message, Object batchFigures,
            Object rejectedPayees) {
        BatchFigures figures = null;
        try {
            figures = JSON.convertValue(batchFigures, BatchFigures.class);
        } catch (IllegalArgumentException e) {
            LOG.warn("Variable {} isn't a batch's figures; sending the status push without them", BATCH_FIGURES);
        }
        return BulkPaymentStatusUpdate.of(clientCorrelationId, batchId, figures, message, rejectedPayees(rejectedPayees));
    }

    /**
     * The rejected payees as Zeebe returns them (a list of maps), or none. A value that doesn't read as rejected payees
     * is left out, so the callback still goes (PHEE-542).
     */
    static List<RejectedPayee> rejectedPayees(Object variable) {
        if (!(variable instanceof List<?> list)) {
            return List.of();
        }
        try {
            return JSON.convertValue(list, JSON.getTypeFactory().constructCollectionType(List.class, RejectedPayee.class));
        } catch (IllegalArgumentException e) {
            LOG.warn("Variable {} isn't a list of rejected payees; sending the callback without it", REJECTED_PAYEES);
            return List.of();
        }
    }
}
