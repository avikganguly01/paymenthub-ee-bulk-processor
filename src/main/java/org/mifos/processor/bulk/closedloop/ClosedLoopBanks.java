package org.mifos.processor.bulk.closedloop;

import java.util.HashMap;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Where the programme role reaches each contracted bank's account service (PHEE-486): {@code closedloop.ams-url} for
 * every bank, unless {@code closedloop.banks.<tenant>.ams-url} names another. The default is this Payment Hub's own
 * connector-ams-mifosx, which serves every tenant here; a bank on another Payment Hub is configuration only.
 */
@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "closedloop")
public class ClosedLoopBanks {

    /** Whether payee accounts and programme funds are checked before a CLOSEDLOOP hand-off. */
    private boolean checksEnabled = true;

    private String amsUrl = "http://paymenthub-ee-connector-ams-mifosx:70";

    private Map<String, Bank> banks = new HashMap<>();

    /** The bank's tenant at its account service: {@code closedloop.banks.<bank>.tenant}, else the bank's name. */
    public String tenantOf(String bank) {
        Bank configured = bank == null || banks == null ? null : banks.get(bank);
        return configured != null && configured.getTenant() != null && !configured.getTenant().isBlank() ? configured.getTenant() : bank;
    }

    /** The account service URL for the bank. */
    public String amsUrlOf(String bank) {
        Bank configured = bank == null || banks == null ? null : banks.get(bank);
        return configured != null && configured.getAmsUrl() != null && !configured.getAmsUrl().isBlank() ? configured.getAmsUrl() : amsUrl;
    }

    @Getter
    @Setter
    public static class Bank {

        private String amsUrl;

        /** The bank's tenant there, as connector-bulk's {@code hand-off.banks.<bank>.tenant}. */
        private String tenant;
    }
}
