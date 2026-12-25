package org.mifos.processor.bulk.steps;

import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FORMATTING_FAILED;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.FORMATTING_STANDARD;

import java.util.Map;
import org.mifos.connector.common.worker.TryAgainException;
import org.mifos.processor.bulk.format.Standard;
import org.mifos.processor.bulk.properties.BatchFlowProperties;
import org.springframework.stereotype.Service;

/** With the standard {@code DEFAULT} a batch file stays as it is. No other standard can be written to one. */
@Service
public class Formatting {

    private final Standard standard;

    public Formatting(BatchFlowProperties config) {
        // a name that isn't a standard stops the start
        this.standard = Standard.valueOf(config.formatting().standard());
    }

    public Map<String, Object> run(Map<String, Object> variables) {
        if (standard != Standard.DEFAULT) {
            throw new TryAgainException("A batch file can't be written in the " + standard + " format");
        }
        return Map.of(FORMATTING_FAILED, false, FORMATTING_STANDARD, standard.name());
    }
}
