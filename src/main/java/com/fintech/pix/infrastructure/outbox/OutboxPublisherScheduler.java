package com.fintech.pix.infrastructure.outbox;

import com.fintech.pix.domain.model.OutboxEvent;
import com.fintech.pix.domain.model.OutboxStatus;
import com.fintech.pix.domain.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxPublisherScheduler {

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${app.kafka.topics.pix-requested}")
    private String pixRequestedTopic;

    @Value("${outbox.publisher.batch-size:50}")
    private int batchSize;

    @Scheduled(fixedDelayString = "${outbox.publisher.fixed-delay-ms:500}")
    @Transactional
    public void processOutboxEvents() {
        List<OutboxEvent> events = outboxRepository.findPendingForUpdateSkipLocked(PageRequest.of(0, batchSize));

        if (events.isEmpty()) {
            return;
        }

        log.info("Outbox publisher picked up {} events for processing", events.size());

        for (OutboxEvent event : events) {
            try {
                kafkaTemplate.send(pixRequestedTopic, event.getAggregateId(), event.getPayload()).get();
                event.setStatus(OutboxStatus.PUBLISHED);
                log.debug("Successfully published outbox event id: {} for tx: {}", event.getId(), event.getAggregateId());
            } catch (Exception e) {
                log.error("Failed to publish outbox event id: {}. Error: {}", event.getId(), e.getMessage());
                event.setRetryCount(event.getRetryCount() + 1);
                if (event.getRetryCount() >= 5) {
                    event.setStatus(OutboxStatus.FAILED);
                }
            }
            outboxRepository.save(event);
        }
    }
}
