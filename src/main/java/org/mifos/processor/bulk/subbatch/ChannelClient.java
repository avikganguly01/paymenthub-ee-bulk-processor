package org.mifos.processor.bulk.subbatch;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.HEADER_CLIENT_CORRELATION_ID;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Map;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;
import lombok.extern.slf4j.Slf4j;
import org.apache.hc.client5.http.ConnectTimeoutException;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.mifos.processor.bulk.properties.ChannelProperties;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

/** Sends a row to channel, which starts its payment. */
@Slf4j
@Component
public class ChannelClient {

    /** UNCLEAR: the payment may have started. */
    enum Answer {
        SENT, REFUSED, UNCLEAR
    }

    private final RestClient http;
    private final String channel;

    public ChannelClient(RestClient http, ChannelProperties channel) {
        this.http = http;
        this.channel = channel.hostname();
    }

    /** Throws ResourceAccessException only when no connection could be made. */
    Answer send(String endpoint, Map<String, String> headers, String body) {
        String id = headers.get(HEADER_CLIENT_CORRELATION_ID);
        try {
            int status = http.post().uri(URI.create(channel + endpoint)).headers(all -> all.setAll(headers))
                    .contentType(MediaType.APPLICATION_JSON).body(body).exchange((request, answer) -> answer.getStatusCode().value());
            if (status == 200) {
                return Answer.SENT;
            }
            log.warn("Channel answered {} to transaction {}", status, id);
            // 409: a request with this ID is still running. 406: the payment may have started. After any other 4xx it
            // didn't
            return status >= 400 && status < 500 && status != 409 && status != 406 ? Answer.REFUSED : Answer.UNCLEAR;
        } catch (ResourceAccessException e) {
            if (notConnected(e.getCause())) {
                throw e;
            }
            log.warn("Channel gave no answer to transaction {}: {}", id, e.getCause().getClass().getSimpleName());
            return Answer.UNCLEAR;
        }
    }

    private static boolean notConnected(Throwable cause) {
        return cause instanceof ConnectException || cause instanceof ConnectTimeoutException
                || cause instanceof ConnectionRequestTimeoutException || cause instanceof UnknownHostException
                || cause instanceof NoRouteToHostException || cause instanceof SSLHandshakeException
                || cause instanceof SSLPeerUnverifiedException;
    }
}
