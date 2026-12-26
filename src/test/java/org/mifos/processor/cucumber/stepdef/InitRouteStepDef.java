package org.mifos.processor.cucumber.stepdef;

import static com.google.common.truth.Truth.assertThat;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import java.util.UUID;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.gsma.dto.GSMATransaction;
import org.mifos.processor.bulk.schema.Transaction;
import org.mifos.processor.bulk.subbatch.SubBatches;
import org.springframework.beans.factory.annotation.Autowired;

public class InitRouteStepDef extends BaseStepDef {

    private static final String AMOUNT = "100";
    private static final String CURRENCY = "INR";
    private static final String PAYER = "1234567890";
    private static final String PAYEE = "0987654321";

    @Autowired
    private SubBatches subBatches;

    /** What the last step called gave back. */
    private Object result;

    @Given("the service is loaded")
    public void theServiceIsLoaded() {
        assertThat(subBatches).isNotNull();
    }

    @When("I call the payment-mode-validation route with {string} payment mode")
    public void callPaymentModeValidationRoute(String mode) {
        result = subBatches.requestMode(mode, false) != null;
    }

    @Then("I should get a non null exchange variable")
    public void exchangeVariableNullCheck() {
        assertThat(result).isNotNull();
    }

    @And("{string} exchange variable should be {string}")
    public void exchangeVariableBooleanCheck(String variableKey, String variableValue) {
        assertThat(result.toString()).isEqualTo(variableValue);
    }

    @When("I call the runtime-payload route with {string} payment mode")
    public void callRuntimePayloadTestRoute(String mode) {
        Transaction transaction = new Transaction();
        transaction.setId(0);
        transaction.setRequestId(UUID.randomUUID().toString());
        transaction.setPaymentMode(mode);
        transaction.setAmount(AMOUNT);
        transaction.setPayerIdentifierType("MSISDN");
        transaction.setPayeeIdentifierType("MSISDN");
        transaction.setPayerIdentifier(PAYER);
        transaction.setPayeeIdentifier(PAYEE);
        transaction.setCurrency(CURRENCY);
        result = externalApiPayloadConfig.getApiPayloadSetter(mode).apply(transaction, false);
    }

    @And("The body should be of GSMA parcelable")
    public void gsmaBodyDeserializeCheck() {
        String body = (String) result;

        GSMATransaction gsmaTransaction;
        try {
            gsmaTransaction = objectMapper.readValue(body, GSMATransaction.class);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
        assertThat(gsmaTransaction.getAmount()).isEqualTo(AMOUNT);
        assertThat(gsmaTransaction.getCurrency()).isEqualTo(CURRENCY);
        assertThat(gsmaTransaction.getDebitParty()[0].getValue()).isEqualTo(PAYER);
        assertThat(gsmaTransaction.getCreditParty()[0].getValue()).isEqualTo(PAYEE);
    }

    @And("The body should be of MOJALOOP parcelable")
    public void mojaloopBodyDeserializeCheck() {
        String body = (String) result;

        TransactionChannelRequestDTO payload;
        try {
            payload = objectMapper.readValue(body, TransactionChannelRequestDTO.class);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
        assertThat(payload.getAmount().getAmount()).isEqualTo(AMOUNT);
        assertThat(payload.getAmount().getCurrency()).isEqualTo(CURRENCY);
        assertThat(payload.getPayer().getPartyIdInfo().getPartyIdentifier()).isEqualTo(PAYER);
        assertThat(payload.getPayee().getPartyIdInfo().getPartyIdentifier()).isEqualTo(PAYEE);
    }
}
