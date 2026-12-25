package org.mifos.processor.bulk.api;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mifos.processor.bulk.recording.BulkRecording;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

@ExtendWith(OutputCaptureExtension.class)
class UnreadableBodyTest extends BulkRecording {

    @Test
    void aBodyThatCannotBeReadStaysOutOfTheLog(CapturedOutput log) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);

        service.postForEntity("/authorization/callback", new HttpEntity<>("{\"clientCorrelationId\": Zanele}", headers), String.class);

        assertThat(log).doesNotContain("Zanele");
    }
}
