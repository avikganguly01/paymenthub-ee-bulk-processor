package org.mifos.processor.bulk.camel.routes;

public enum RouteId {

    PARTY_LOOKUP("direct:partyLookup"), APPROVAL("direct:approval"), BATCH_STATUS("direct:batchStatus"), INIT_SUB_BATCH(
            "direct:init-sub-batches");

    private final String value;

    RouteId(String s) {
        value = s;
    }

    public String getValue() {
        return value;
    }
}
