package org.mifos.processor.bulk.camel.routes;

import static org.mifos.processor.bulk.camel.config.CamelProperties.LOCAL_FILE_PATH;
import static org.mifos.processor.bulk.camel.config.CamelProperties.OVERRIDE_HEADER;
import static org.mifos.processor.bulk.camel.config.CamelProperties.RESULT_TRANSACTION_LIST;
import static org.mifos.processor.bulk.camel.config.CamelProperties.SERVER_FILE_NAME;
import static org.mifos.processor.bulk.camel.config.CamelProperties.TRANSACTION_LIST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_AMOUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_COUNT;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.REJECTED_PAYEES;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.RESULT_FILE;

import io.camunda.zeebe.client.ZeebeClient;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.mifos.processor.bulk.schema.BatchAccountLookupResponseDTO;
import org.mifos.processor.bulk.schema.BeneficiaryDTO;
import org.mifos.processor.bulk.schema.RejectedPayee;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.schema.TransactionResult;
import org.mifos.processor.bulk.utility.Amounts;
import org.mifos.processor.bulk.utility.Utils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class AccountLookupCallbackRoute extends BaseRouteBuilder {

    @Autowired
    private ZeebeClient zeebeClient;

    /**
     * Count and amount of one callback's approved transactions. Returned rather than kept in fields: this route is a
     * singleton, and callbacks for different batches run at the same time. The amount is exact ({@code BigDecimal}); it
     * is published as a plain decimal string ({@code totalApprovedAmount}), the amount {@code AuthorizationWorker} asks
     * the payer's bank to authorize.
     */
    public record ApprovedTotals(int count, BigDecimal amount) {
    }

    @Override
    @SuppressWarnings("unchecked")
    public void configure() throws Exception {
        from("direct:accountLookupCallback").id("direct:accountLookupCallback")
                .log("Starting route " + RouteId.ACCOUNT_LOOKUP_CALLBACK.name()).to("direct:download-file")
                .to("direct:get-transaction-array").to("direct:batch-account-lookup-callback")
                .process(exchange -> exchange.setProperty(OVERRIDE_HEADER, true));
        from("direct:batch-account-lookup-callback").id("direct:batch-account-lookup-callback").process(exchange -> {
            String serverFileName = exchange.getProperty(SERVER_FILE_NAME, String.class);
            String resultFile = String.format("Result_%s", serverFileName);
            BatchAccountLookupResponseDTO batchAccountLookupCallback = objectMapper
                    .readValue(exchange.getProperty("batchAccountLookupCallback", String.class), BatchAccountLookupResponseDTO.class);
            List<Transaction> transactionList = exchange.getProperty(TRANSACTION_LIST, List.class);
            List<TransactionResult> transactionResultList = new ArrayList<>();
            List<Transaction> updatedTransactionList = new ArrayList<>();
            Map<String, Object> variables = new HashMap<>();

            List<RejectedPayee> rejected = new ArrayList<>();
            ApprovedTotals approved = updateTransactionStatus(transactionList, batchAccountLookupCallback.getBeneficiaryDTOList(),
                    transactionResultList, updatedTransactionList, rejected);
            exchange.setProperty(PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_AMOUNT, approved.amount().toPlainString());
            exchange.setProperty(PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_COUNT, approved.count());
            exchange.setProperty(RESULT_TRANSACTION_LIST, transactionResultList);
            exchange.setProperty(RESULT_FILE, resultFile);
            exchange.setProperty(TRANSACTION_LIST, updatedTransactionList);
            Long workflowInstanceKey = Long.valueOf(exchange.getProperty("workflowInstanceKey").toString());
            variables.put(PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_AMOUNT, approved.amount().toPlainString());
            variables.put(PARTY_LOOKUP_SUCCESSFUL_TRANSACTION_COUNT, approved.count());
            // the payees left out, for the source's callback (PHEE-542)
            // with the rows the intake checks left out, if any (PHEE-490)
            variables.put(REJECTED_PAYEES, InitSubBatchRoute.withRejected(exchange.getProperty(REJECTED_PAYEES), rejected, objectMapper));
            if (!rejected.isEmpty()) {
                logger.info("Batch account lookup left out {} of {} payees", rejected.size(), transactionList.size());
            }
            if (zeebeClient != null) {

                zeebeClient.newSetVariablesCommand(workflowInstanceKey).variables(variables).send().join();
            }
        })
                // setting localfilepath as result file to make sure result file is uploaded
                .log("updating orignal").setProperty(LOCAL_FILE_PATH, exchangeProperty(SERVER_FILE_NAME))
                .setProperty(OVERRIDE_HEADER, constant(true)).to("direct:update-file").to("direct:upload-file")
                .log("updating failed transaction").setProperty(TRANSACTION_LIST, exchangeProperty(RESULT_TRANSACTION_LIST))
                .setProperty(LOCAL_FILE_PATH, exchangeProperty(RESULT_FILE)).setProperty(OVERRIDE_HEADER, constant(true))
                .to("direct:update-result-file").to("direct:upload-file");
    }

    public ApprovedTotals updateTransactionStatus(List<Transaction> transactionList, List<BeneficiaryDTO> batchAccountLookupResponseDTO,
            List<TransactionResult> transactionResultList, List<Transaction> updatedTransactionList, List<RejectedPayee> rejected) {
        int count = 0;
        BigDecimal amount = BigDecimal.ZERO;

        for (Transaction transaction : transactionList) {
            Optional<BeneficiaryDTO> matchingBeneficiary = batchAccountLookupResponseDTO.stream()
                    .filter(beneficiary -> transaction.getPayeeIdentifier().equals(beneficiary.getPayeeIdentity())).findFirst();

            if (matchingBeneficiary.isPresent()) {
                // a non-numeric amount can't get here: direct:get-transaction-array (Amounts.sum) fails the batch first
                count++;
                amount = amount.add(Amounts.of(transaction));
                // Store financialAddress in accountNumber field for reconciliation
                // DO NOT overwrite payeeIdentifier - keep the MSISDN for party lookup!
                String financialAddress = matchingBeneficiary.get().getFinancialAddress();
                transaction.setAccountNumber(financialAddress);
                transaction.setPayeeDfspId(matchingBeneficiary.get().getBankingInstitutionCode());
                updatedTransactionList.add(transaction);
            } else {
                TransactionResult transactionResult = Utils.mapToResultDTO(transaction);
                transactionResult.setErrorCode("404");
                transactionResult.setErrorDescription("Payee Identifier not found");
                transactionResult.setStatus("Failed");
                transactionResultList.add(transactionResult);
                rejected.add(RejectedPayee.notRegistered(transaction));
            }
        }
        return new ApprovedTotals(count, amount);
    }

}
