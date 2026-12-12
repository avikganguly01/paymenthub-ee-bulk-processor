package org.mifos.processor.bulk.utility;

import java.util.Optional;
import org.mifos.processor.bulk.schema.CamelApiResponse;

/**
 * Where an accepted hand-off's answer is kept beyond this pod's memory, so a repeat after a restart, or one taken by
 * another replica, gets the crediting batch the first started (PHEE-486).
 */
public interface HandOffRecords {

    /** The answer the hand-off with this key got, if one is kept. */
    Optional<CamelApiResponse> find(String key);

    /** Keeps an accepted hand-off's answer. */
    void save(String key, CamelApiResponse response);

    /** Keeps nothing: for tests, and a deployment without a bucket. */
    HandOffRecords NONE = new HandOffRecords() {

        @Override
        public Optional<CamelApiResponse> find(String key) {
            return Optional.empty();
        }

        @Override
        public void save(String key, CamelApiResponse response) {}
    };
}
