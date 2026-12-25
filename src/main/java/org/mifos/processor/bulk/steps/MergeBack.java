package org.mifos.processor.bulk.steps;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.BATCH_ID;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INIT_FAILURE_SUB_BATCHES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.INIT_SUCCESS_SUB_BATCHES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MERGE_COMPLETED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MERGE_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MERGE_FILE_LIST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.MERGE_ITERATION;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.RESULT_FILE;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.SUB_BATCHES;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.mifos.processor.bulk.file.BatchFiles;
import org.mifos.processor.bulk.properties.AwsProperties;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.mifos.processor.bulk.utility.Utils;
import org.springframework.stereotype.Service;

/** Merges the files of a batch, two in each run, until one is left. The workflow runs the step until then. */
@Slf4j
@Service
public class MergeBack {

    private final BatchFiles files;
    private final boolean enabled;
    private final String bucketUrl;

    public MergeBack(BatchFiles files, BatchFlowProperties config, AwsProperties aws) {
        this.files = files;
        this.enabled = config.mergeback().enable();
        this.bucketUrl = aws.s3BaseUrl();
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> run(Map<String, Object> variables) {
        int iteration = (int) variables.getOrDefault(MERGE_ITERATION, 1);
        List<String> paid = resultFiles((List<String>) variables.get(INIT_SUCCESS_SUB_BATCHES));
        List<String> failed = resultFiles((List<String>) variables.get(INIT_FAILURE_SUB_BATCHES));
        List<String> toMerge = (List<String>) variables.get(MERGE_FILE_LIST);
        if (toMerge == null) {
            toMerge = present(Stream.of(paid, failed, (List<String>) variables.get(SUB_BATCHES)).flatMap(List::stream).toList());
        }
        if (toMerge.size() > 1) {
            // never the name of an input: a second run of this step would add the same rows again
            String merged = System.currentTimeMillis() + "_" + variables.get(BATCH_ID) + (iteration == 1 ? "" : "_" + iteration) + ".csv";
            files.merge(toMerge.get(0), toMerge.get(1), merged);
            log.info("Merged files {} and {} into {}", toMerge.get(0), toMerge.get(1), merged);
            toMerge = new ArrayList<>(toMerge.subList(2, toMerge.size()));
            toMerge.add(0, merged);
        }

        boolean completed = toMerge.size() <= 1;
        Map<String, Object> result = new HashMap<>();
        result.put(INIT_SUCCESS_SUB_BATCHES, paid);
        result.put(INIT_FAILURE_SUB_BATCHES, failed);
        result.put(MERGE_FILE_LIST, toMerge);
        result.put(MERGE_ITERATION, iteration + 1);
        result.put(MERGE_COMPLETED, completed);
        if (completed || enabled) {
            result.put(MERGE_FAILED, false);
        }
        if (completed && !toMerge.isEmpty()) {
            result.put(RESULT_FILE, Utils.getAwsFileUrl(bucketUrl, toMerge.get(0)));
        }
        return result;
    }

    private static List<String> resultFiles(List<String> subBatches) {
        return subBatches.stream().map(file -> "Result_" + file).toList();
    }

    /**
     * Result_ files are only written for sub-batches that go through a BULK-type payment mode (connector-bulk) or that
     * fail; PAYMENT-type modes (e.g. MOJALOOP) never produce one.
     */
    private List<String> present(List<String> names) {
        List<String> missing = names.stream().filter(name -> !files.exists(name)).toList();
        if (!missing.isEmpty()) {
            log.info("Skipping files absent from the bucket: {}", missing);
        }
        return names.stream().filter(name -> !missing.contains(name)).toList();
    }
}
