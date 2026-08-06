package com.fintech.pix.infrastructure.client;

import com.fintech.pix.application.dto.PartnerIntegrationEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Random;

@Component
@Slf4j
public class PartnerBankClientMock {

    private final Random random = new Random();

    public boolean processTransaction(PartnerIntegrationEvent event) {
        log.info("Calling Partner Bank API for transactionId: {}...", event.getTransactionId());
        try {
            // Simulate partner bank 2-second latency requirement
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }

        // Simulate 95% success rate to demonstrate resilience/retries
        boolean isSuccess = random.nextInt(100) < 95;
        if (isSuccess) {
            log.info("Partner Bank APPROVED transactionId: {}", event.getTransactionId());
        } else {
            log.warn("Partner Bank TEMPORARY FAILURE for transactionId: {}", event.getTransactionId());
        }
        return isSuccess;
    }
}
