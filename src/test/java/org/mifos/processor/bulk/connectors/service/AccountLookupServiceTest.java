package org.mifos.processor.bulk.connectors.service;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.identityaccountmapper.dto.AccountMapperRequestDTO;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-511: a non-2xx from account-mapper's batch lookup was only logged, so the worker completed and the batch waited
 * for a callback that never came.
 */
class AccountLookupServiceTest {

    private HttpServer accountMapper;
    private volatile int status;
    private AccountLookupService service;

    @BeforeEach
    void setUp() throws Exception {
        accountMapper = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        accountMapper.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            // account-mapper answers with a JSON ResponseDTO
            byte[] body = "{\"responseCode\":\"00\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        accountMapper.start();
        service = new AccountLookupService();
        ReflectionTestUtils.setField(service, "retrofitService", new RetrofitService());
    }

    @AfterEach
    void tearDown() {
        accountMapper.stop(0);
    }

    private void call() throws Exception {
        String base = "http://127.0.0.1:" + accountMapper.getAddress().getPort() + "/";
        service.accountLookupCall(base, base + "accountLookup", new AccountMapperRequestDTO("1", "tenant-a", List.of()), Map.of());
    }

    @Test
    void aRejectedLookupFailsTheCall() {
        status = 400;

        assertThatThrownBy(this::call).isInstanceOf(IllegalStateException.class).hasMessageContaining("400");
    }

    @Test
    void anAcceptedLookupDoesNot() {
        status = 202;

        assertThatCode(this::call).doesNotThrowAnyException();
    }
}
