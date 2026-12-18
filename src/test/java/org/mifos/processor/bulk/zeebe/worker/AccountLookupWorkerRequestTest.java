package org.mifos.processor.bulk.zeebe.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYEE_IDENTITY;
import static org.mifos.processor.bulk.camel.config.CamelProperties.PAYMENT_MODALITY;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.IS_RTP_REQUEST;
import static org.mifos.processor.bulk.zeebe.ZeebeVariables.TENANT_ID;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import io.camunda.zeebe.client.api.worker.JobHandler;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.processor.bulk.properties.IdentityAccountMapperProperties;
import org.mockito.ArgumentCaptor;

/**
 * PHEE-484: what the account lookup job sends. A payee with a modality is looked up by its GovStack code; one whose ID
 * type has none is still looked up, by its ID type, which account-mapper answers as not found, so the job completes and
 * the flow takes its failure path instead of stopping at an incident.
 */
class AccountLookupWorkerRequestTest {

    private final ZeebeClient zeebe = mock(ZeebeClient.class, RETURNS_DEEP_STUBS);
    private final ProducerTemplate producer = mock(ProducerTemplate.class);
    private final JobClient jobClient = mock(JobClient.class, RETURNS_DEEP_STUBS);
    private JobHandler handler;

    @BeforeEach
    void startTheWorker() throws ReflectiveOperationException {
        AccountLookupWorker worker = new AccountLookupWorker();
        set(worker, AccountLookupWorker.class, "zeebeClient", zeebe);
        set(worker, AccountLookupWorker.class, "producerTemplate", producer);
        set(worker, AccountLookupWorker.class, "camelContext", new DefaultCamelContext());
        set(worker, AccountLookupWorker.class, "objectMapper", new ObjectMapper());
        set(worker, AccountLookupWorker.class, "identityAccountMapperProperties",
                new IdentityAccountMapperProperties("http://account-mapper", "/accountLookup", "/accountLookupCallback", "/beneficiary",
                        "/batchAccountLookupCallback", 3, Duration.ofSeconds(10)));
        worker.setup();
        ArgumentCaptor<JobHandler> captor = ArgumentCaptor.forClass(JobHandler.class);
        verify(zeebe.newWorker().jobType("accountLookup")).handler(captor.capture());
        handler = captor.getValue();
    }

    @Test
    void anMsisdnPayeeIsLookedUpAsMobileMoney() throws Exception {
        Exchange sent = lookUp("MSISDN", "0495822412");

        assertThat(sent.getProperty(PAYMENT_MODALITY)).isEqualTo("01");
        assertThat(sent.getProperty(PAYEE_IDENTITY)).isEqualTo("0495822412");
        verify(jobClient).newCompleteCommand(7L);
    }

    @Test
    void anAccountIdPayeeIsLookedUpAsABankAccount() throws Exception {
        assertThat(lookUp("ACCOUNT_ID", "000000001").getProperty(PAYMENT_MODALITY)).isEqualTo("00");
    }

    @Test
    void anEmailPayeeIsLookedUpByItsIdTypeAndTheJobCompletes() throws Exception {
        Exchange sent = lookUp("EMAIL", "payee@example.test");

        assertThat(sent.getProperty(PAYMENT_MODALITY)).isEqualTo("EMAIL");
        verify(jobClient).newCompleteCommand(7L);
        verify(jobClient, never()).newFailCommand(anyLong());
        verify(jobClient, never()).newThrowErrorCommand(anyLong());
    }

    private Exchange lookUp(String idType, String identifier) throws Exception {
        String request = """
                {"payer":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"0413356886"}},
                 "payee":{"partyIdInfo":{"partyIdType":"%s","partyIdentifier":"%s"}},
                 "amount":{"amount":"5","currency":"USD"}}""".formatted(idType, identifier);
        Map<String, Object> variables = new HashMap<>();
        variables.put(IS_RTP_REQUEST, false);
        variables.put(TENANT_ID, "greenbank");
        variables.put(CHANNEL_REQUEST, request);
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(7L);
        when(job.getVariablesAsMap()).thenReturn(variables);

        handler.handle(jobClient, job);

        ArgumentCaptor<Exchange> exchange = ArgumentCaptor.forClass(Exchange.class);
        verify(producer).send(eq("direct:send-account-lookup"), exchange.capture());
        return exchange.getValue();
    }

    private static void set(Object target, Class<?> owner, String name, Object value) throws ReflectiveOperationException {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
