package com.enterprise.producer.service;

import com.enterprise.producer.dto.NotificationEvent;
import com.enterprise.producer.dto.NotificationRequest;
import com.enterprise.producer.exception.KafkaPublishException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
public class NotificationProducerService {

    private final KafkaTemplate<String, NotificationEvent> kafkaTemplate;
    private final String notificationTopic;
    private final Counter successCounter;
    private final Counter failureCounter;

    public NotificationProducerService(
            KafkaTemplate<String, NotificationEvent> kafkaTemplate,
            @Value("${app.kafka.topics.notification}") String notificationTopic,
            MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.notificationTopic = notificationTopic;
        this.successCounter = Counter.builder("kafka.producer.messages.success")
                .tag("topic", notificationTopic)
                .description("Total successful Kafka messages sent")
                .register(meterRegistry);
        this.failureCounter = Counter.builder("kafka.producer.messages.failure")
                .tag("topic", notificationTopic)
                .description("Total failed Kafka messages")
                .register(meterRegistry);
    }

    public CompletableFuture<String> publishNotification(NotificationRequest request) {
        String correlationId = UUID.randomUUID().toString();
        MDC.put("correlationId", correlationId);

        NotificationEvent event = mapToEvent(request, correlationId);
        String partitionKey = event.getTargetUserId(); // same user → same partition (ordering)

        log.info("Publishing notification event | correlationId={} | userId={} | type={}",
                correlationId, event.getTargetUserId(), event.getType());

        CompletableFuture<SendResult<String, NotificationEvent>> future =
                kafkaTemplate.send(notificationTopic, partitionKey, event);

        return future.handle((result, ex) -> {
            if (ex != null) {
                failureCounter.increment();
                log.error("Failed to publish notification event | correlationId={} | error={}",
                        correlationId, ex.getMessage(), ex);
                throw new KafkaPublishException("Failed to publish notification: " + ex.getMessage(), ex);
            }
            successCounter.increment();
            log.info("Notification event published successfully | correlationId={} | topic={} | partition={} | offset={}",
                    correlationId,
                    result.getRecordMetadata().topic(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            MDC.clear();
            return correlationId;
        });
    }

    public String publishNotificationSync(NotificationRequest request) {
        try {
            return publishNotification(request).get();
        } catch (Exception e) {
            throw new KafkaPublishException("Synchronous publish failed: " + e.getMessage(), e);
        }
    }

    private NotificationEvent mapToEvent(NotificationRequest request, String correlationId) {
        return NotificationEvent.builder()
                .targetUserId(request.getTargetUserId())
                .targetDeviceToken(request.getTargetDeviceToken())
                .targetTopic(request.getTargetTopic())
                .title(request.getTitle())
                .body(request.getBody())
                .imageUrl(request.getImageUrl())
                .data(request.getData())
                .type(request.getType())
                .priority(request.getPriority())
                .correlationId(correlationId)
                .build();
    }
}
