package org.mifos.processor.bulk.camel.routes;

public enum RouteId {

    PARTY_LOOKUP("direct:partyLookup"), APPROVAL("direct:approval"), BATCH_STATUS("direct:batchStatus"), SEND_CALLBACK(
            "direct:sendCallback"), SEND_FAILURE_CALLBACK("direct:sendFailureCallback"), INIT_SUB_BATCH(
                    "direct:init-sub-batches"), BATCH_AGGREGATE("direct:batch-aggregate"), ACCOUNT_LOOKUP(
                            "direct:accountLookup"), ACCOUNT_LOOKUP_CALLBACK("direct:accountLookupCallback");

    private final String value;

    RouteId(String s) {
        value = s;
    }

    public String getValue() {
        return value;
    }
}
