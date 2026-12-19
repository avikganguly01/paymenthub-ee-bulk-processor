package org.mifos.processor.bulk.camel.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.schema.Transaction;

/**
 * PHEE-507: ordering added to the list it was iterating, so the first new key threw ConcurrentModificationException and
 * every batch failed at ordering, which is on by default.
 */
class OrderingRouteTest {

    private static Transaction row(int id, String paymentMode, String currency) {
        Transaction transaction = new Transaction();
        transaction.setId(id);
        transaction.setPaymentMode(paymentMode);
        transaction.setCurrency(currency);
        return transaction;
    }

    @Test
    void groupsEveryRowByTheFieldInOrderOfFirstAppearance() {
        List<Transaction> rows = List.of(row(1, "mojaloop", "USD"), row(2, "closedloop", "USD"), row(3, "mojaloop", "USD"),
                row(4, "closedloop", "USD"), row(5, "gsma", "USD"));

        assertThat(OrderingRoute.order(rows, "paymentMode")).extracting(Transaction::getId).containsExactly(1, 3, 2, 4, 5);
    }

    @Test
    void anotherFieldAndANullValueAreGroupedToo() {
        List<Transaction> rows = List.of(row(1, "m", "USD"), row(2, "m", null), row(3, "m", "EUR"), row(4, "m", "USD"), row(5, "m", null));

        assertThat(OrderingRoute.order(rows, "currency")).extracting(Transaction::getId).containsExactly(1, 4, 2, 5, 3);
    }

    /** The validator accepts camelCase names; the route matched snake_case ones only. */
    @Test
    void theValidatorsCamelCaseNamesAndTheSnakeCaseOnesBothWork() {
        List<Transaction> rows = List.of(row(1, "m", "USD"), row(2, "c", "USD"), row(3, "m", "USD"));
        rows.get(0).setPayeeDfspId("bank-b");
        rows.get(1).setPayeeDfspId("bank-a");
        rows.get(2).setPayeeDfspId("bank-a");

        assertThat(OrderingRoute.order(rows, "payeeDfspId")).extracting(Transaction::getId).containsExactly(1, 2, 3);
        assertThat(OrderingRoute.order(rows, "paymentMode")).extracting(Transaction::getId).containsExactly(1, 3, 2);
        assertThat(OrderingRoute.order(rows, "payment_mode")).extracting(Transaction::getId).containsExactly(1, 3, 2);
    }
}
