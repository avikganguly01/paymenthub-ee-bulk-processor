package org.mifos.processor.bulk.recording;

import com.amazonaws.SdkClientException;
import com.amazonaws.services.s3.model.AmazonS3Exception;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.mifos.processor.bulk.file.FileTransferService;
import org.springframework.web.multipart.MultipartFile;

/** The bucket as a map. Like {@code AwsFileTransferImpl}, it deletes the local file after an upload. */
public class BucketInMemory implements FileTransferService {

    private final Map<String, byte[]> files = new ConcurrentHashMap<>();
    private final AtomicInteger failures = new AtomicInteger();
    private final AtomicInteger uploads = new AtomicInteger(Integer.MAX_VALUE);

    /** The next calls fail as if the storage couldn't be reached. */
    public void failNext(int calls) {
        failures.set(calls);
    }

    /** This many uploads work, the later ones fail. */
    public void failUploadsAfter(int uploads) {
        this.uploads.set(uploads);
    }

    public void clear() {
        files.clear();
        failures.set(0);
        uploads.set(Integer.MAX_VALUE);
    }

    public void put(String name, String content) {
        files.put(name, content.getBytes(StandardCharsets.UTF_8));
    }

    public String content(String name) {
        byte[] content = files.get(name);
        return content == null ? null : new String(content, StandardCharsets.UTF_8);
    }

    public Set<String> names() {
        return new TreeSet<>(files.keySet());
    }

    @Override
    public byte[] downloadFile(String fileName, String bucketName) {
        reach(bucketName);
        byte[] content = files.get(fileName);
        if (content == null) {
            AmazonS3Exception missing = new AmazonS3Exception("The specified key does not exist.");
            missing.setErrorCode("NoSuchKey");
            missing.setStatusCode(404);
            throw missing;
        }
        return content;
    }

    @Override
    public String uploadFile(File file, String bucketName) {
        reach(bucketName);
        if (uploads.getAndDecrement() <= 0) {
            throw new SdkClientException("Unable to execute HTTP request");
        }
        try {
            files.put(file.getName(), Files.readAllBytes(file.toPath()));
            Files.delete(file.toPath());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return file.getName();
    }

    @Override
    public String uploadFile(MultipartFile file, String bucketName) {
        throw new UnsupportedOperationException();
    }

    @Override
    public InputStream streamFile(String fileName, String bucketName) {
        return new ByteArrayInputStream(downloadFile(fileName, bucketName));
    }

    @Override
    public void deleteFile(String fileName, String bucketName) {
        reach(bucketName);
        files.remove(fileName);
    }

    @Override
    public boolean fileExists(String fileName, String bucketName) {
        reach(bucketName);
        return files.containsKey(fileName);
    }

    private void reach(String bucketName) {
        if (failures.getAndUpdate(left -> Math.max(left - 1, 0)) > 0) {
            throw new SdkClientException("Unable to execute HTTP request");
        }
        if (!"paymenthub-ee".equals(bucketName)) {
            throw new IllegalArgumentException("Wrong bucket: " + bucketName);
        }
    }
}
