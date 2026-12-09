package io.pulseledger.ingestion;

import io.pulseledger.ingestion.config.IngestionProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Entry point for the PulseLedger Java 21 Virtual Threads event ingestion service.
 */
@SpringBootApplication
@EnableConfigurationProperties(IngestionProperties.class)
public class PulseLedgerApplication {

    public static void main(String[] args) {
        SpringApplication.run(PulseLedgerApplication.class, args);
    }
}
