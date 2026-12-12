package org.mifos.processor.bulk.camel.routes;

import static org.mifos.processor.bulk.camel.config.CamelProperties.CALLBACK_RESPONSE_CODE;
import static org.mifos.processor.bulk.camel.config.CamelProperties.REGISTERING_INSTITUTE_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_FIGURES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CALLBACK_SUCCESS;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CLIENT_CORRELATION_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.COMPLETION_RATE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_CODE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.ERROR_DESCRIPTION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MAX_CALLBACK_RETRY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PHASES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.InetAddress;
import java.net.URI;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.mifos.processor.bulk.properties.CallbackProperties;
import org.mifos.processor.bulk.schema.BatchCallbackDTO;
import org.mifos.processor.bulk.schema.BatchFigures;
import org.mifos.processor.bulk.schema.BulkPaymentStatusUpdate;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.utility.CallbackUrls;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Component
public class SendCallbackRoute extends BaseRouteBuilder {

    /** Exchange property: "http" or "https", the checked callback URL's scheme; unset when there's no valid URL. */
    static final String CALLBACK_TARGET_SCHEME = "callbackTargetScheme";

    /** Exchange property: why the callback URL can't be used; unset when it can. */
    static final String CALLBACK_REJECTED = "callbackRejected";

    /** The failure callback's connect and response timeouts, in milliseconds. */
    long failureConnectTimeoutMs = 5_000;
    long failureResponseTimeoutMs = 30_000;

    /** Exchange property: the message of a failed batch's callback. */
    public static final String FAILURE_MESSAGE = "failureCallbackMessage";

    private String allowedHosts;

    private boolean blockLocalAddresses;

    @Override
    @SuppressWarnings("unchecked")
    public void configure() throws Exception {
        Set<String> callbackHosts = CallbackUrls.parseAllowedHosts(allowedHosts);
        failureCallbackRoute(callbackHosts);
        /**
         * Base route for kicking off callback. Performs below tasks. Sends Callback to the set url Checks of response
         * code is anything not 2xx then retries
         */

        from(RouteId.SEND_CALLBACK.getValue()).id(RouteId.SEND_CALLBACK.getValue()).log("Starting route " + RouteId.SEND_CALLBACK.name())
                .log("Sending callback for Batch Processing").setHeader(Exchange.HTTP_METHOD, constant("POST")).process(exchange -> {
                    prepare(exchange, String.format("The Batch Aggregation API was complete with : %s",
                            exchange.getProperty(COMPLETION_RATE).toString()), callbackHosts);
                })
                // Send the callback if a URL is provided
                .choice().when(exchangeProperty(CALLBACK_TARGET_SCHEME).isNotNull()).setHeader(Exchange.HTTP_METHOD, constant("POST"))
                // the scheme is "http" or "https" (checked above), so this only ever picks one of the two HTTP
                // components
                .toD("${exchangeProperty." + CALLBACK_TARGET_SCHEME + "}://callback?throwExceptionOnFailure=false")
                .log(LoggingLevel.INFO, "Callback answered ${header.CamelHttpResponseCode}").otherwise()
                .log("Not sending the batch callback: no valid callback URL").end()
                // Check the response code (runs at route level regardless of URL presence)
                .choice().when(header(Exchange.HTTP_RESPONSE_CODE).regex("^2\\d{2}$"))
                .log(LoggingLevel.INFO, "Callback sending was successful").process(exchange -> {
                    List phases = exchange.getProperty(PHASES, List.class);
                    exchange.setProperty(CALLBACK_RESPONSE_CODE, exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE));
                    exchange.setProperty(CALLBACK_RETRY, 1);
                    exchange.setProperty(CALLBACK_SUCCESS, true);
                    eliminatePhases(exchange);
                }).when(exchange -> noCallbackAsked(exchange.getProperty(CALLBACK, String.class))).process(exchange -> {
                    // nobody asked for a callback, so there's nothing to send: a batch handed off by connector-bulk,
                    // which polls for its results. It failed the batch once it had paid every row (PHEE-486)
                    logger.info("Batch {} has no callback URL: no callback sent", exchange.getProperty(BATCH_ID));
                    eliminatePhases(exchange);
                    exchange.setProperty(CALLBACK_RETRY, 1);
                    exchange.setProperty(CALLBACK_SUCCESS, true);
                    // the BPMN's gateway after the callback tests responseCode, and a null one is an incident; 200, as
                    // the worker sets when no callback is due yet
                    exchange.setProperty(CALLBACK_RESPONSE_CODE, 200);
                }).otherwise().log(LoggingLevel.ERROR, "Callback request was unsuccessful").process(exchange -> {
                    String rejected = exchange.getProperty(CALLBACK_REJECTED, String.class);
                    if (rejected != null) {
                        // a URL that can't be sent to fails the same way on every retry: no retries, and the reason
                        // is the error
                        eliminatePhases(exchange);
                        exchange.setProperty(CALLBACK_RETRY, exchange.getProperty(MAX_CALLBACK_RETRY, Integer.class));
                        exchange.setProperty(CALLBACK_SUCCESS, false);
                        exchange.setProperty(ERROR_DESCRIPTION, "Callback not sent: " + rejected);
                        return;
                    }
                    int retry = exchange.getProperty(CALLBACK_RETRY, Integer.class);
                    int maxRetry = exchange.getProperty(MAX_CALLBACK_RETRY, Integer.class);
                    if (retry >= maxRetry) {
                        List<Integer> phases = exchange.getProperty(PHASES, List.class);
                        logger.info("Retry Exhausted, setting Callback as Failed");
                        eliminatePhases(exchange);
                        exchange.setProperty(CALLBACK_RESPONSE_CODE, exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE));
                        exchange.setProperty(CALLBACK_SUCCESS, false);
                        exchange.setProperty(ERROR_DESCRIPTION, callbackFailure(exchange));
                        exchange.setProperty(ERROR_CODE, exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE));
                    } else {
                        retry++;
                        logger.info("Retry Left {}, Setting Callback as Failed and Retrying...", (maxRetry - retry));
                        exchange.setProperty(CALLBACK_RETRY, retry);
                    }
                    exchange.setProperty(CALLBACK_RESPONSE_CODE, exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE));
                    exchange.setProperty(CALLBACK_SUCCESS, false);
                    exchange.setProperty(ERROR_DESCRIPTION, callbackFailure(exchange));
                    exchange.setProperty(ERROR_CODE, exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE));
                });
    }

    /** Whether the batch asked for no callback: no URL at all. A URL that can't be used is still a failure. */
    static boolean noCallbackAsked(String callbackUrl) {
        return callbackUrl == null || callbackUrl.isBlank();
    }

    /**
     * The rejected payees as Zeebe returns them (a list of maps), or none. A value that doesn't read as rejected payees
     * is logged and left out, so the callback still goes (PHEE-542).
     */
    static List<RejectedPayee> rejectedPayees(Object variable, ObjectMapper objectMapper) {
        if (!(variable instanceof List<?> list) || list.isEmpty()) {
            return List.of();
        }
        try {
            return objectMapper.convertValue(list, objectMapper.getTypeFactory().constructCollectionType(List.class, RejectedPayee.class));
        } catch (IllegalArgumentException e) {
            LoggerFactory.getLogger(SendCallbackRoute.class).warn(
                    "Variable {} isn't a list of rejected payees; sending the callback without it: {}", REJECTED_PAYEES, e.getMessage());
            return List.of();
        }
    }

    /**
     * The callback's JSON body: clientCorrelationId, batchId and message, plus numberOfFailedCases and
     * failedAccountLookups when the account lookup left payees out (PHEE-542).
     */
    static String callbackBody(String clientCorrelationId, String batchId, String message, Object rejectedPayeesVariable,
            ObjectMapper objectMapper) throws Exception {
        List<RejectedPayee> rejected = rejectedPayees(rejectedPayeesVariable, objectMapper);
        return objectMapper.writeValueAsString(new BatchCallbackDTO(clientCorrelationId, batchId, message,
                rejected.isEmpty() ? null : rejected.size(), rejected.isEmpty() ? null : rejected));
    }

    /**
     * A GovStack batch's push: {@link BulkPaymentStatusUpdate}, from the batch's figures at its last aggregate (null
     * figures when there are none, or they don't read), with the message as the note (PHEE-492). requestId is the
     * source's X-CorrelationID, which the batch request carried.
     */
    static String statusUpdateBody(String clientCorrelationId, String batchId, String message, Object figuresVariable,
            Object rejectedPayeesVariable, ObjectMapper objectMapper) throws Exception {
        BatchFigures figures = null;
        if (figuresVariable instanceof java.util.Map<?, ?>) {
            try {
                figures = objectMapper.convertValue(figuresVariable, BatchFigures.class);
            } catch (IllegalArgumentException e) {
                LoggerFactory.getLogger(SendCallbackRoute.class).warn(
                        "Variable {} isn't a batch's figures; sending the status push without them: {}", BATCH_FIGURES, e.getMessage());
            }
        }
        return objectMapper.writeValueAsString(BulkPaymentStatusUpdate.of(clientCorrelationId, batchId, figures, message,
                rejectedPayees(rejectedPayeesVariable, objectMapper)));
    }

    /**
     * Checks the callback URL and sets the request: the URI and scheme when it can be used, {@link #CALLBACK_REJECTED}
     * with the reason when it can't, and the JSON body ({@link #callbackBody}).
     */
    private void prepare(Exchange exchange, String message, Set<String> callbackHosts) throws Exception {
        // checked again here: a process started before this check existed, or by another route, may hold
        // any
        // value. The URL goes in CamelHttpUri for a fixed HTTP endpoint, never into an endpoint URI, so it
        // can't name another Camel component (PHEE-515)
        String callbackUrl = exchange.getProperty(CALLBACK, String.class);
        exchange.removeProperty(CALLBACK_TARGET_SCHEME);
        exchange.removeProperty(CALLBACK_REJECTED);
        if (noCallbackAsked(callbackUrl)) {
            exchange.setProperty(CALLBACK_REJECTED, "no callback URL");
        } else {
            try {
                URI target = CallbackUrls.check(callbackUrl, callbackHosts);
                if (blockLocalAddresses) {
                    CallbackUrls.checkAddress(target, InetAddress::getAllByName);
                }
                exchange.getIn().removeHeaders("CamelHttp*");
                exchange.getIn().setHeader(Exchange.HTTP_URI, target.toString());
                exchange.setProperty(CALLBACK_TARGET_SCHEME, target.getScheme().toLowerCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                logger.error("Not sending the batch callback: {}", e.getMessage());
                exchange.setProperty(CALLBACK_REJECTED, e.getMessage());
            }
        }
        logger.info("Callback body: {}", message);
        String batchId = exchange.getProperty(BATCH_ID, String.class);
        String clientCorrelationId = exchange.getProperty(CLIENT_CORRELATION_ID, String.class);
        ObjectMapper mapper = new ObjectMapper();
        boolean govStack = StringUtils.hasText(exchange.getProperty(REGISTERING_INSTITUTE_ID, String.class));
        exchange.getIn()
                .setBody(govStack
                        ? statusUpdateBody(clientCorrelationId, batchId, message, exchange.getProperty(BATCH_FIGURES),
                                exchange.getProperty(REJECTED_PAYEES), mapper)
                        : callbackBody(clientCorrelationId, batchId, message, exchange.getProperty(REJECTED_PAYEES), mapper));
    }

    /**
     * The failed batch's callback (PHEE-512): the client was never told that its batch failed. One attempt, no retry
     * loop: {@link #CALLBACK_SUCCESS} says whether the target answered 2xx, {@link #ERROR_DESCRIPTION} why not.
     */
    private void failureCallbackRoute(Set<String> callbackHosts) {
        from(RouteId.SEND_FAILURE_CALLBACK.getValue()).id(RouteId.SEND_FAILURE_CALLBACK.getValue())
                .process(exchange -> prepare(exchange, exchange.getProperty(FAILURE_MESSAGE, String.class), callbackHosts)).choice()
                .when(exchangeProperty(CALLBACK_TARGET_SCHEME).isNotNull()).setHeader(Exchange.HTTP_METHOD, constant("POST"))
                // timeouts: a target that never answers mustn't hold the failed batch past the job's timeout (and
                // reactivate the job, sending the callback twice)
                .toD("${exchangeProperty." + CALLBACK_TARGET_SCHEME + "}://callback?throwExceptionOnFailure=false&connectTimeout="
                        + failureConnectTimeoutMs + "&responseTimeout=" + failureResponseTimeoutMs)
                .log(LoggingLevel.INFO, "Failure callback answered ${header.CamelHttpResponseCode}").end().process(exchange -> {
                    Object status = exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE);
                    boolean delivered = exchange.getProperty(CALLBACK_REJECTED) == null && status != null
                            && String.valueOf(status).matches("^2\\d{2}$");
                    exchange.setProperty(CALLBACK_SUCCESS, delivered);
                    if (!delivered) {
                        String rejected = exchange.getProperty(CALLBACK_REJECTED, String.class);
                        exchange.setProperty(ERROR_DESCRIPTION,
                                rejected != null ? "Callback not sent: " + rejected : callbackFailure(exchange));
                    }
                });
    }

    /**
     * The error to record for a failed callback: its status, not the target's response body. The body went into the
     * Zeebe variables (exported to Elasticsearch), so a callback URL pointed at an internal service read its answer
     * back (PHEE-515).
     */
    private static String callbackFailure(Exchange exchange) {
        Object status = exchange.getIn().getHeader(Exchange.HTTP_RESPONSE_CODE);
        return status == null ? "Callback failed: no HTTP response" : "Callback answered HTTP " + status;
    }

    @SuppressWarnings("unchecked")
    public void eliminatePhases(Exchange exchange) {
        List<Integer> phases = exchange.getProperty(PHASES, List.class);
        int completionRate = exchange.getProperty(COMPLETION_RATE, Integer.class);

        phases.removeIf(phase -> phase <= completionRate);

        exchange.setProperty(PHASES, phases);
    }

    /**
     * From {@link CallbackProperties} (PHEE-547: these were {@code @Value} fields). Named after the class, so a
     * subclass's can't override it.
     */
    @Autowired
    void useCallbackPropertiesForSendCallbackRoute(CallbackProperties callback) {
        this.allowedHosts = callback.allowedHosts();
        this.blockLocalAddresses = callback.blockLocalAddresses();
    }
}
