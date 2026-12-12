package org.mifos.processor.bulk.utility;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.mifos.processor.bulk.file.FileTransferService;
import org.mifos.processor.bulk.properties.ApplicationProperties;
import org.mifos.processor.bulk.schema.CamelApiResponse;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

/**
 * Hand-off answers kept in the bucket, one object per hand-off: {@code handoff-<sha-256 of the key>.json} with its
 * status and body (PHEE-486). A read or write that fails is logged and treated as nothing kept: the in-memory record
 * still covers a repeat on this pod, and channel's key stops a row being paid twice.
 */
@Slf4j
@Component
public class BucketHandOffRecords implements HandOffRecords {

    private final FileTransferService files;
    private final String bucket;
    private final ObjectMapper objectMapper;

    public BucketHandOffRecords(@Qualifier("awsStorage") FileTransferService files, ApplicationProperties application,
            ObjectMapper objectMapper) {
        this.files = files;
        this.bucket = application.bucketName();
        this.objectMapper = objectMapper;
    }

    static String objectName(String key) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
            return "handoff-" + HexFormat.of().formatHex(digest) + ".json";
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is missing", e);
        }
    }

    @Override
    public Optional<CamelApiResponse> find(String key) {
        String name = objectName(key);
        try {
            if (!files.fileExists(name, bucket)) {
                return Optional.empty();
            }
            JsonNode kept = objectMapper.readTree(files.downloadFile(name, bucket));
            return Optional.of(new CamelApiResponse(kept.path("body").asText(), kept.path("status").asInt()));
        } catch (IOException | RuntimeException e) {
            log.warn("Couldn't read the kept answer of hand-off {} ({}): {}", key, name, e.toString());
            return Optional.empty();
        }
    }

    @Override
    public void save(String key, CamelApiResponse response) {
        String name = objectName(key);
        try {
            Path dir = Files.createTempDirectory("handoff");
            File file = dir.resolve(name).toFile();
            try {
                ObjectNode kept = objectMapper.createObjectNode().put("status", response.getStatus()).put("body", response.getBody());
                Files.writeString(file.toPath(), objectMapper.writeValueAsString(kept), StandardCharsets.UTF_8);
                files.uploadFile(file, bucket);
            } finally {
                Files.deleteIfExists(file.toPath());
                Files.deleteIfExists(dir);
            }
        } catch (IOException | RuntimeException e) {
            log.error("Couldn't keep the answer of hand-off {} ({}): a repeat after a restart would start another crediting batch: {}", key,
                    name, e.toString());
        }
    }
}
