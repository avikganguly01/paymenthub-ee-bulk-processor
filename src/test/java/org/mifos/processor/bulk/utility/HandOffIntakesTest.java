package org.mifos.processor.bulk.utility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.file.FileTransferService;
import org.mifos.processor.bulk.properties.ApplicationProperties;
import org.mifos.processor.bulk.schema.ApiResponse;

/** PHEE-486: a retried hand-off started a second crediting batch with the same rows. */
class HandOffIntakesTest {

    private final HandOffIntakes intakes = new HandOffIntakes(Duration.ofSeconds(5));

    private final AtomicInteger starts = new AtomicInteger();

    private ApiResponse startBatch() {
        return new ApiResponse("{\"PollingPath\":\"/batch/Summary/batch-" + starts.incrementAndGet() + "\"}", 202);
    }

    @Test
    void aRepeatedHandOffGetsTheFirstCreditingBatch() {
        String key = HandOffIntakes.keyOf("redbank", "programme-1", "corr-1");

        ApiResponse first = intakes.once(key, this::startBatch);
        ApiResponse repeat = intakes.once(key, this::startBatch);

        assertThat(starts).hasValue(1);
        assertThat(repeat.getBody()).isEqualTo(first.getBody());
    }

    @Test
    void anotherSubBatchOrTenantIsNotARepeat() {
        intakes.once(HandOffIntakes.keyOf("redbank", "programme-1", "corr-1"), this::startBatch);
        intakes.once(HandOffIntakes.keyOf("redbank", "programme-1", "corr-2"), this::startBatch);
        intakes.once(HandOffIntakes.keyOf("bluebank", "programme-1", "corr-1"), this::startBatch);

        assertThat(starts).hasValue(3);
    }

    @Test
    void anIntakeThatIsNotAHandOffAlwaysStarts() {
        assertThat(HandOffIntakes.keyOf("redbank", null, "corr-1")).isNull();
        assertThat(HandOffIntakes.keyOf("redbank", "programme-1", " ")).isNull();

        intakes.once(null, this::startBatch);
        intakes.once(null, this::startBatch);

        assertThat(starts).hasValue(2);
    }

    @Test
    void aRefusedOrFailedHandOffCanBeRetried() {
        String key = HandOffIntakes.keyOf("redbank", "programme-1", "corr-1");

        intakes.once(key, () -> new ApiResponse("{}", 400));
        assertThatThrownBy(() -> intakes.once(key, () -> {
            throw new IllegalStateException("zeebe down");
        })).isInstanceOf(IllegalStateException.class);
        intakes.once(key, this::startBatch);
        intakes.once(key, this::startBatch);

        assertThat(starts).hasValue(1);
    }

    @Test
    void aRepeatWhileTheFirstIsStartingWaitsForIt() throws Exception {
        String key = HandOffIntakes.keyOf("redbank", "programme-1", "corr-1");
        CountDownLatch firstStarting = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        CompletableFuture<ApiResponse> first = CompletableFuture.supplyAsync(() -> intakes.once(key, () -> {
            firstStarting.countDown();
            await(release);
            return startBatch();
        }));
        assertThat(firstStarting.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<ApiResponse> repeat = CompletableFuture.supplyAsync(() -> intakes.once(key, this::startBatch));
        release.countDown();

        assertThat(repeat.get(5, TimeUnit.SECONDS).getBody()).isEqualTo(first.get(5, TimeUnit.SECONDS).getBody());
        assertThat(starts).hasValue(1);
    }

    @Test
    void aRepeatWhileTheFirstIsStillStartingAfterTheWaitGets409() throws Exception {
        HandOffIntakes impatient = new HandOffIntakes(Duration.ofMillis(50));
        String key = HandOffIntakes.keyOf("redbank", "programme-1", "corr-1");
        CountDownLatch firstStarting = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<ApiResponse> first = CompletableFuture.supplyAsync(() -> impatient.once(key, () -> {
            firstStarting.countDown();
            await(release);
            return startBatch();
        }));
        assertThat(firstStarting.await(5, TimeUnit.SECONDS)).isTrue();

        assertThat(impatient.once(key, this::startBatch).getStatus()).isEqualTo(409);
        release.countDown();
        first.get(5, TimeUnit.SECONDS);
        assertThat(starts).hasValue(1);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void aRepeatAfterARestartGetsTheKeptAnswer() {
        // PHEE-486 review: the in-memory record alone was lost on a restart, and the repeat started a second batch
        java.util.Map<String, ApiResponse> bucket = new java.util.HashMap<>();
        HandOffRecords kept = new HandOffRecords() {

            @Override
            public java.util.Optional<ApiResponse> find(String key) {
                return java.util.Optional.ofNullable(bucket.get(key));
            }

            @Override
            public void save(String key, ApiResponse response) {
                bucket.put(key, response);
            }
        };
        String key = HandOffIntakes.keyOf("redbank", "programme-1", "corr-1");

        ApiResponse first = new HandOffIntakes(Duration.ofSeconds(5), kept).once(key, this::startBatch);
        ApiResponse afterRestart = new HandOffIntakes(Duration.ofSeconds(5), kept).once(key, this::startBatch);

        assertThat(starts).hasValue(1);
        assertThat(afterRestart.getBody()).isEqualTo(first.getBody());
    }

    /** The form in which every version stores it. */
    @Test
    void anAnswerInTheBucketIsFound() {
        FileTransferService bucket = mock(FileTransferService.class);
        String name = BucketHandOffRecords.objectName("redbank|p|c");
        when(bucket.fileExists(name, "batches")).thenReturn(true);
        when(bucket.downloadFile(name, "batches"))
                .thenReturn("{\"status\":202,\"body\":\"{\\\"PollingPath\\\":\\\"/b-1\\\"}\"}".getBytes(StandardCharsets.UTF_8));

        ApiResponse kept = new BucketHandOffRecords(bucket, new ApplicationProperties("batches"), new ObjectMapper()).find("redbank|p|c")
                .orElseThrow();

        assertThat(kept.getStatus()).isEqualTo(202);
        assertThat(kept.getBody()).isEqualTo("{\"PollingPath\":\"/b-1\"}");
    }

    @Test
    void aRefusedHandOffIsNotKept() {
        java.util.List<String> saved = new java.util.ArrayList<>();
        HandOffRecords kept = new HandOffRecords() {

            @Override
            public java.util.Optional<ApiResponse> find(String key) {
                return java.util.Optional.empty();
            }

            @Override
            public void save(String key, ApiResponse response) {
                saved.add(key);
            }
        };

        new HandOffIntakes(Duration.ofSeconds(5), kept).once(HandOffIntakes.keyOf("redbank", "p", "c"), () -> new ApiResponse("{}", 400));

        assertThat(saved).isEmpty();
    }

    @Test
    void theKeptObjectIsNamedByAHashOfTheKey() {
        assertThat(BucketHandOffRecords.objectName("redbank|p|c")).matches("handoff-[0-9a-f]{64}\\.json")
                .isEqualTo(BucketHandOffRecords.objectName("redbank|p|c")).isNotEqualTo(BucketHandOffRecords.objectName("redbank|p|d"));
    }
}
