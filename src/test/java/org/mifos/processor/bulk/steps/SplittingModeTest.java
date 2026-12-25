package org.mifos.processor.bulk.steps;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.Transaction;

/**
 * A sub-batch is paid in its first row's payment mode, so a sub-batch mixing CLOSEDLOOP and MOJALOOP rows paid them all
 * one way: every sub-batch now has one payment mode (PHEE-486).
 */
class SplittingModeTest {

    private static Transaction row(String requestId, String payeeBank, String mode) {
        Transaction row = new Transaction();
        row.setRequestId(requestId);
        row.setPayeeDfspId(payeeBank);
        row.setPaymentMode(mode);
        return row;
    }

    private static List<List<String>> ids(List<List<Transaction>> subBatches) {
        return subBatches.stream().map(b -> b.stream().map(Transaction::getRequestId).toList()).toList();
    }

    @Test
    void withAccountLookup_oneSubBatchPerPayeeBankAndMode() {
        List<Transaction> rows = List.of(row("r1", "redbank", "CLOSEDLOOP"), row("r2", "redbank", "MOJALOOP"),
                row("r3", "bluebank", "MOJALOOP"), row("r4", "redbank", "closedloop"));

        assertThat(ids(Splitting.byPayeeBankAndMode(rows))).containsExactly(List.of("r1", "r4"), List.of("r2"), List.of("r3"));
    }

    @Test
    void withoutAccountLookup_sizedSubBatchesOfOneModeEach() {
        List<Transaction> rows = List.of(row("r1", null, "CLOSEDLOOP"), row("r2", null, "MOJALOOP"), row("r3", null, "CLOSEDLOOP"),
                row("r4", null, "CLOSEDLOOP"));

        assertThat(ids(Splitting.subBatchesByMode(rows, 2))).containsExactly(List.of("r1", "r3"), List.of("r4"), List.of("r2"));
    }

    @Test
    void aBatchMixingModesIsNeverLeftWhole() {
        assertThat(Splitting.needsSplit(List.of(row("r1", null, "CLOSEDLOOP"), row("r2", null, "MOJALOOP")), 10)).isTrue();
        assertThat(Splitting.needsSplit(List.of(row("r1", null, "CLOSEDLOOP"), row("r2", null, "closedloop")), 10)).isFalse();
        assertThat(Splitting.needsSplit(List.of(row("r1", null, "CLOSEDLOOP"), row("r2", null, "CLOSEDLOOP")), 1)).isTrue();
    }

    @Test
    void rowsWithNoModeAreASubBatchOfTheirOwn() {
        List<Transaction> rows = List.of(row("r1", null, "MOJALOOP"), row("r2", null, null), row("r3", null, "MOJALOOP"));

        assertThat(ids(Splitting.subBatchesByMode(rows, 5))).containsExactly(List.of("r1", "r3"), List.of("r2"));
    }
}
