package org.mifos.processor.cucumber;

import io.cucumber.spring.CucumberContextConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;

@CucumberContextConfiguration
@SpringBootTest
@ActiveProfiles("test")
// the BFF credentials have no defaults (PHEE-515)
@TestPropertySource(properties = { "operations-app.username=test-user", "operations-app.password=test-password" })
public class CucumberContext {}
