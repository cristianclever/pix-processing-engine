package com.fintech.pix.infrastructure.client;

import com.fintech.pix.application.dto.PartnerIntegrationEvent;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import io.github.resilience4j.timelimiter.annotation.TimeLimiter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Random;
import java.util.concurrent.CompletableFuture;

@Component
@Slf4j
public class PartnerBankClientMock {

    private final Random random = new Random();

    /**
     * O Resilience4j TimeLimiter exige que métodos assíncronos/protegidos por timeout
     * retornem CompletableFuture ou CompletionStage em cenários não-reativos.
     */
    @CircuitBreaker(name = "partnerBank", fallbackMethod = "fallbackProcessTransaction")
    @TimeLimiter(name = "partnerBank")
    @Retry(name = "partnerBank")
    public CompletableFuture<Boolean> processTransaction(PartnerIntegrationEvent event) {
        return CompletableFuture.supplyAsync(() -> {
            log.info("Calling Partner Bank API for transactionId: {}...", event.getTransactionId());

            try {
                // Simula a latência base do parceiro (~2s)
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Execution interrupted", e);
            }

            // Simula falha randômica (99% de taxa de sucesso) para testar a resiliência
            boolean isSuccess = random.nextInt(100) < 99;
            if (!isSuccess) {
                log.warn("Partner Bank TEMPORARY FAILURE for transactionId: {}   [{}]", event.getTransactionId(),isSuccess);
                throw new RuntimeException("Partner Bank system unavailable");
            }

            log.info("Partner Bank APPROVED transactionId: {}", event.getTransactionId());
            return true;
        });
    }

    /**
     * Fallback executado quando:
     * 1. O Circuit Breaker estiver ABERTO.
     * 2. O TimeLimiter estourar o tempo (Timeout).
     * 3. As tentativas de Retry se exaurirem.
     */
    public CompletableFuture<Boolean> fallbackProcessTransaction(PartnerIntegrationEvent event, Throwable throwable) {
        log.error("FALLBACK triggered for transactionId: {}. Reason: {}",
                event.getTransactionId(), throwable.getMessage());

        // Retorna false informando que a integração no parceiro falhou/degradou
        return CompletableFuture.completedFuture(false);
    }
}