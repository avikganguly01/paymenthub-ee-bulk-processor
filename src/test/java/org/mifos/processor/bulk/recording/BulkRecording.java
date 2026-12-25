package org.mifos.processor.bulk.recording;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.request;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.http.Fault;
import com.github.tomakehurst.wiremock.verification.LoggedRequest;
import io.camunda.zeebe.client.ZeebeClient;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.mifos.connector.common.worker.WorkerHarness;
import org.mifos.connector.common.worker.WorkerHarness.Outcome;
import org.mifos.processor.bulk.file.FileStorageService;
import org.mifos.processor.bulk.file.FileStorageServiceImpl;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.web.multipart.MultipartFile;

/**
 * Runs the whole service with WorkerHarness as Zeebe, a map as the bucket and one WireMock as every HTTP service it
 * calls. The tests record what the service does. They were written against the Camel routes, so that replacing those
 * can be shown to change nothing, and must not depend on Camel to compile.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = { "server.ssl.enabled=false",
        "kafka.bootstrapAddress=localhost:9092", "channel.hostname=https://localhost:${channel.port}/ch",
        "operations-app.contactpoint=${others.url}/ops", "operations-app.username=bulk", "operations-app.password=p%ss w+rd",
        "identity_account_mapper.hostname=${others.url}", "closedloop.ams-url=${others.url}/bank",
        "batch-authorization.contactpoint=${others.url}/authorizer",
        "batch-authorization.callback-url=https://bulk.example/authorization/callback", "callback.block-local-addresses=false",
        "camel.disable-ssl=true" })
@Import(BulkRecording.StandIns.class)
public abstract class BulkRecording {

    /** Every step the other way round. */
    @Retention(RetentionPolicy.RUNTIME)
    @TestPropertySource(properties = { "config.batchAggregate.enable=false", "config.partylookup.enable=false",
            "config.authorization.enabled=false", "config.approval.enable=false", "config.ordering.enable=false",
            "config.splitting.enable=false", "config.formatting.enable=true", "config.formatting.standard=GSMA",
            "config.mergeback.enable=true", "config.deduplication.enabled=false", "closedloop.checks-enabled=false" })
    protected @interface StepsSwitched {}

    /**
     * As shipped: no batch authorizer, no callback to a local address, and certificates are checked. Approval is off,
     * so that a workflow that mixes it up with authorization is noticed.
     */
    @Retention(RetentionPolicy.RUNTIME)
    @TestPropertySource(properties = { "batch-authorization.contactpoint=", "callback.block-local-addresses=true",
            "camel.disable-ssl=false", "config.approval.enable=false" })
    protected @interface AsShipped {}

    /** The first line of a file the service writes. */
    protected static final String HEADER = "id,request_id,payment_mode,payer_identifier_type,payer_identifier,payee_identifier_type,"
            + "payee_identifier,amount,currency,note,account_number,batch_id,cycle,payee_dfsp_id,program_shortcode\n";

    /** The first line of a report of failed rows. */
    protected static final String RESULT_HEADER = "id,request_id,payment_mode,payer_identifier_type,payer_identifier,payee_identifier_type,"
            + "payee_identifier,amount,currency,note,program_shortcode,cycle,status,error_code,error_description,batch_id,payee_dfsp_id\n";

    // Without http2PlainDisabled, WireMock loses the body of a request that offers to switch to HTTP/2.
    protected static final WireMockServer OTHERS = new WireMockServer(options().dynamicPort().dynamicHttpsPort().http2PlainDisabled(true));

    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, SerializationFeature.INDENT_OUTPUT);

    /** Headers that don't count. The one of WireMock's answer comes back with the next row. */
    private static final Set<String> NOT_RECORDED = Set.of("host", "user-agent", "accept", "accept-encoding", "connection",
            "content-length", "transfer-encoding", "matched-stub-id", "x-date");

    /** JSON is UTF-8, so saying it adds nothing. */
    private static final Pattern JSON_CHARSET = Pattern.compile("(?i)(application/json); ?charset=utf-8");
    private static final Pattern UUIDS = Pattern.compile("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}");

    static {
        OTHERS.start();
    }

    protected static final String OTHERS_URL = "http://localhost:" + OTHERS.port();

    @TestConfiguration
    static class StandIns {

        @Bean
        WorkerHarness harness() {
            return new WorkerHarness();
        }

        @Bean
        @Primary
        ZeebeClient harnessClient(WorkerHarness harness) {
            return harness.client();
        }

        @Bean
        @Primary
        @Qualifier("awsStorage")
        BucketInMemory bucketInMemory() {
            return new BucketInMemory();
        }

        /**
         * The service reads an uploaded file from the working directory and from "/", which is the same folder only in
         * its container. The name returned here leads to the file from both.
         */
        @Bean
        @Primary
        FileStorageService uploads() {
            return new FileStorageServiceImpl() {

                @Override
                public String save(MultipartFile file) {
                    Path saved = Path.of(super.save(file)).toAbsolutePath();
                    return "../".repeat(saved.getNameCount()) + saved.getRoot().relativize(saved).toString().replace('\\', '/');
                }
            };
        }
    }

    @Autowired
    protected WorkerHarness zeebe;

    @Autowired
    protected BucketInMemory bucket;

    @Autowired
    protected TestRestTemplate service;

    @DynamicPropertySource
    static void others(DynamicPropertyRegistry registry) {
        registry.add("others.url", () -> OTHERS_URL);
        // HTTPS with a certificate that nobody signed
        registry.add("channel.port", OTHERS::httpsPort);
    }

    private List<Path> earlierFiles;

    @BeforeEach
    void forgetEarlierTests() throws IOException {
        OTHERS.resetAll();
        zeebe.clear();
        bucket.clear();
        earlierFiles = localCopies();
    }

    @AfterEach
    void deleteLocalCopies() throws IOException {
        for (Path file : localCopies()) {
            if (!earlierFiles.contains(file)) {
                Files.delete(file);
            }
        }
    }

    private static List<Path> localCopies() throws IOException {
        try (Stream<Path> files = Files.list(Path.of(""))) {
            return files.filter(file -> file.toString().matches(".*\\.(csv|txt)")).toList();
        }
    }

    protected static void answer(String method, String path, int status, String body) {
        OTHERS.stubFor(request(method, urlPathMatching(path))
                .willReturn(aResponse().withStatus(status).withHeader("Content-Type", "application/json").withBody(body)));
    }

    /** The request arrives, and the connection ends without an answer. */
    protected static void loseAnswer(String method, String path) {
        OTHERS.stubFor(request(method, urlPathMatching(path)).willReturn(aResponse().withFault(Fault.EMPTY_RESPONSE)));
    }

    /**
     * The requests the service sent, first to last: method, address, headers and body. The keys of a JSON body are
     * sorted.
     */
    protected static List<String> sent() {
        return OTHERS.getAllServeEvents().reversed().stream().map(event -> asText(event.getRequest())).toList();
    }

    private static String asText(LoggedRequest request) {
        String body = request.getBodyAsString();
        String headers = request.getHeaders().all().stream().filter(header -> !NOT_RECORDED.contains(header.key().toLowerCase(Locale.ROOT)))
                .filter(header -> !body.isEmpty() || !header.keyEquals("Content-Type"))
                .map(header -> header.key().toLowerCase(Locale.ROOT) + ": " + String.join(", ", header.values()) + "\n").sorted()
                .map(header -> JSON_CHARSET.matcher(header).replaceAll("$1")).collect(Collectors.joining());
        return request.getMethod() + " " + request.getUrl() + "\n" + headers + (body.startsWith("{") ? json(parsed(body)) : body);
    }

    protected ResponseEntity<String> upload(String path, Map<String, String> headers, String name, String content) {
        HttpHeaders sent = new HttpHeaders();
        headers.forEach(sent::set);
        ByteArrayResource file = new ByteArrayResource(content.getBytes(StandardCharsets.UTF_8)) {

            @Override
            public String getFilename() {
                return name;
            }
        };
        return service.postForEntity(path, new HttpEntity<>(new LinkedMultiValueMap<>(Map.of("data", List.of(file))), sent), String.class);
    }

    protected void breakStorage(String problem) {
        switch (problem) {
            case "unreachable" -> bucket.failNext(99);
            case "not stored" -> bucket.failUploadsAfter(0);
            case "half stored" -> bucket.failUploadsAfter(1);
            default -> {
            }
        }
    }

    /** Runs a job that has to complete, and compares the workflow's variables afterwards. */
    protected void completes(String jobType, Map<String, Object> job, String added) {
        assertThat(json(after(job, completed(jobType, job)))).isEqualTo(json(after(job, variables(added))));
    }

    protected Map<String, Object> completed(String jobType, Map<String, Object> job) {
        return completed(zeebe.run(jobType, job));
    }

    /** What the step says when Zeebe won't run it again. */
    protected Map<String, Object> completedOnTheLastTry(String jobType, Map<String, Object> job) {
        return completed(zeebe.run(jobType, job, 1, 1));
    }

    protected static Map<String, Object> completed(Outcome outcome) {
        assertThat(outcome.completed()).as("completed; Zeebe was told %s", outcome).isNotNull();
        return outcome.completed();
    }

    /**
     * The workflow has the job's variables with the completion's on top, so a step may leave out what it didn't change.
     */
    protected static Map<String, Object> after(Map<String, Object> job, Map<String, Object> completion) {
        Map<String, Object> variables = new HashMap<>(job);
        variables.putAll(completion);
        return variables;
    }

    protected static Map<String, Object> variables(String json) {
        try {
            return JSON.readValue(json, new TypeReference<>() {});
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** A line of a file with that header: 7 dollars for a phone number that ends in the row's ID. */
    protected static String row(int id, String mode, String batchId, String bank) {
        return "%d,r-%1$d,%s,MSISDN,27710101999,MSISDN,2771010299%1$d,7,USD,x,,%s,,%s,\n".formatted(id, mode, batchId, bank);
    }

    /** The IDs the service made up, as id-1, id-2 and so on. */
    protected static String numbered(String text) {
        Map<String, String> numbers = new HashMap<>();
        return UUIDS.matcher(text).replaceAll(id -> numbers.computeIfAbsent(id.group(), key -> "id-" + (numbers.size() + 1)));
    }

    protected static Object parsed(String json) {
        try {
            return JSON.readValue(json, Object.class);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** JSON with sorted keys. Numbers keep their digits: 100.10 is not 100.1. */
    protected static String json(Object value) {
        try {
            return JSON.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
