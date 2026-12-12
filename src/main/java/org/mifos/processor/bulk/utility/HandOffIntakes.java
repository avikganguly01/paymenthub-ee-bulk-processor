package org.mifos.processor.bulk.utility;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.springframework.stereotype.Component;

/**
 * Starts each hand-off once (PHEE-486). The programme bank's connector-bulk retries its initBatchTransfer job when it
 * failed or timed out after posting, and every retry started another crediting batch with the same rows. A repeat of an
 * accepted hand-off (same tenant, programme batch and {@code X-CorrelationID}) now gets the first one's answer, and a
 * repeat while the first is still starting waits for it.
 *
 * <p>
 * Held in memory, and each accepted answer kept in {@link HandOffRecords} (the bucket), so a repeat after a restart or
 * on another replica gets it too. Two first attempts on two replicas at the same moment, or a pod that dies between
 * starting the batch and keeping its answer, can still start a second crediting batch; channel then keys each row by
 * its programme batch, so the rows are not paid twice.
 * </p>
 */
@Slf4j
@Component
public class HandOffIntakes {

    static final int MAX_REMEMBERED = 10_000;

    static final Duration WAIT_FOR_FIRST = Duration.ofSeconds(60);

    /** What a repeat gets while the first is still starting after {@link #WAIT_FOR_FIRST}. */
    static final int STILL_STARTING = 409;

    private final Map<String, CompletableFuture<CamelApiResponse>> started = new LinkedHashMap<>(16, 0.75f, false) {

        @Override
        protected boolean removeEldestEntry(Map.Entry<String, CompletableFuture<CamelApiResponse>> eldest) {
            return size() > MAX_REMEMBERED;
        }
    };

    private final Duration waitForFirst;

    private final HandOffRecords records;

    @org.springframework.beans.factory.annotation.Autowired
    public HandOffIntakes(HandOffRecords records) {
        this(WAIT_FOR_FIRST, records);
    }

    HandOffIntakes(Duration waitForFirst) {
        this(waitForFirst, HandOffRecords.NONE);
    }

    HandOffIntakes(Duration waitForFirst, HandOffRecords records) {
        this.waitForFirst = waitForFirst;
        this.records = records;
    }

    /** The key a hand-off is known by, or null for an intake that isn't a hand-off. */
    public static String keyOf(String tenant, String programBatchId, String correlationId) {
        if (isBlank(programBatchId) || isBlank(correlationId)) {
            return null;
        }
        return tenant + "|" + programBatchId + "|" + correlationId;
    }

    /**
     * Runs {@code start} unless a hand-off with this key was already accepted or is starting, and returns its answer. A
     * key of null always starts. A failed start (an exception, or an answer that isn't 2xx) is forgotten, so the caller
     * can retry.
     */
    public CamelApiResponse once(String key, Supplier<CamelApiResponse> start) {
        if (key == null) {
            return start.get();
        }
        while (true) {
            CompletableFuture<CamelApiResponse> mine = new CompletableFuture<>();
            CompletableFuture<CamelApiResponse> earlier;
            synchronized (started) {
                earlier = started.putIfAbsent(key, mine);
            }
            if (earlier == null) {
                return startAndRecord(key, mine, start);
            }
            CamelApiResponse first;
            try {
                first = earlier.get(waitForFirst.toMillis(), TimeUnit.MILLISECONDS);
            } catch (ExecutionException e) {
                continue; // the first failed and was forgotten: start it now
            } catch (TimeoutException e) {
                log.warn("Hand-off {} is still starting after {}; answering {}", key, waitForFirst, STILL_STARTING);
                return new CamelApiResponse(
                        "{\"errorInformation\":\"Hand-off still starting\",\"errorDescription\":"
                                + "\"A hand-off with this X-CorrelationID is still being started; retry it\",\"errorCode\":409}",
                        STILL_STARTING);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted waiting for hand-off " + key, e);
            }
            if (accepted(first)) {
                log.info("Repeated hand-off {}; answering with the crediting batch it started", key);
                return first;
            }
            // the first was refused and forgotten: start it now
        }
    }

    private CamelApiResponse startAndRecord(String key, CompletableFuture<CamelApiResponse> mine, Supplier<CamelApiResponse> start) {
        CamelApiResponse response;
        try {
            java.util.Optional<CamelApiResponse> kept = records.find(key);
            if (kept.isPresent() && accepted(kept.get())) {
                log.info("Repeated hand-off {}; answering with the crediting batch it started (kept)", key);
                mine.complete(kept.get());
                return kept.get();
            }
            response = start.get();
        } catch (RuntimeException | Error e) {
            forget(key, mine);
            mine.completeExceptionally(e);
            throw e;
        }
        if (accepted(response)) {
            records.save(key, response);
        } else {
            forget(key, mine);
        }
        mine.complete(response);
        return response;
    }

    private void forget(String key, CompletableFuture<CamelApiResponse> mine) {
        synchronized (started) {
            started.remove(key, mine);
        }
    }

    static boolean accepted(CamelApiResponse response) {
        return response != null && response.getStatus() >= 200 && response.getStatus() < 300;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
