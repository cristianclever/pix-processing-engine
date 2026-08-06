package com.fintech.pix.infrastructure.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fintech.pix.application.dto.PartnerIntegrationEvent;
import com.fintech.pix.domain.model.PixTransaction;
import com.fintech.pix.domain.model.TransactionStatus;
import com.fintech.pix.domain.repository.PixTransactionRepository;
import com.fintech.pix.infrastructure.client.PartnerBankClientMock;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;

@Component
@RequiredArgsConstructor
@Slf4j
public class PixTransactionConsumer {

    private final PartnerBankClientMock partnerBankClient;
    private final PixTransactionRepository transactionRepository;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    private static final String REDIS_STATUS_PREFIX = "pix:status:";
    private static final String REDIS_LOCK_PREFIX = "pix:lock:";

    @KafkaListener(topics = "${app.kafka.topics.pix-requested}", groupId = "${spring.kafka.consumer.group-id}")
    @Transactional
    @SneakyThrows
    public void consumeTransaction(String message) {
        PartnerIntegrationEvent event = objectMapper.readValue(message, PartnerIntegrationEvent.class);
        String txId = event.getTransactionId();

        log.info("Received Kafka event for transactionId: {}", txId);

        // Idempotency / Distributed Lock Check
        Boolean lockAcquired = redisTemplate.opsForValue().setIfAbsent(
                REDIS_LOCK_PREFIX + txId,
                "LOCKED",
                Duration.ofSeconds(30)
        );

        if (Boolean.FALSE.equals(lockAcquired)) {
            log.warn("TransactionId {} is already being processed by another consumer. Skipping.", txId);
            return;
        }

        try {
            PixTransaction transaction = transactionRepository.findById(txId).orElse(null);
            if (transaction != null && transaction.getStatus() != TransactionStatus.PROCESSING) {
                log.info("Transaction {} already has final status {}. Skipping.", txId, transaction.getStatus());
                return;
            }

            // Usamos .get() ou .join() para aguardar o resultado retornado pelo CompletableFuture/TimeLimiter:
            boolean partnerApproved = partnerBankClient.processTransaction(event).get();


            TransactionStatus finalStatus = partnerApproved ? TransactionStatus.SUCCESS : TransactionStatus.FAILED;

            if (transaction != null) {
                transaction.setStatus(finalStatus);
                transactionRepository.save(transaction);
            }

            redisTemplate.opsForValue().set(
                    REDIS_STATUS_PREFIX + txId,
                    finalStatus.name(),
                    Duration.ofHours(24)
            );

            log.info("TransactionId {} updated to status {}", txId, finalStatus);

        } finally {
            redisTemplate.delete(REDIS_LOCK_PREFIX + txId);
        }
    }
}
