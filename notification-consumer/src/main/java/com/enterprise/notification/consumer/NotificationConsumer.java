package com.enterprise.notification.consumer;

import com.enterprise.notification.dto.NotificationEvent;
import com.enterprise.notification.firebase.FirebaseNotificationService;
import com.enterprise.notification.service.NotificationProcessingService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class NotificationConsumer {

    private final NotificationProcessingService processingService;
    private final Counter receivedCounter;
    private final Counter processedCounter;
    private final Counter errorCounter;
    private final Timer processingTimer;

    public NotificationConsumer(
            NotificationProcessingService processingService,
            MeterRegistry meterRegistry) {
        this.processingService = processingService;
        this.receivedCounter = Counter.builder("kafka.consumer.messages.received")
                .tag("topic", "notification-events")
                .register(meterRegistry);
        this.processedCounter = Counter.builder("kafka.consumer.messages.processed")
                .tag("topic", "notification-events")
                .register(meterRegistry);
        this.errorCounter = Counter.builder("kafka.consumer.messages.error")
                .tag("topic", "notification-events")
                .register(meterRegistry);
        this.processingTimer = Timer.builder("kafka.consumer.processing.duration")
                .description("Time spent processing notification events")
                .register(meterRegistry);
    }

    @KafkaListener(
            topics = "${app.kafka.topics.notification}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory",
            concurrency = "3"
    )
    public void consumeNotification(
            @Payload NotificationEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        receivedCounter.increment();

        // Set MDC for structured logging
        MDC.put("correlationId", event.getCorrelationId() != null ? event.getCorrelationId() : "N/A");
        MDC.put("eventId", event.getEventId());
        MDC.put("userId", event.getTargetUserId());

        log.info("Received notification event | topic={} | partition={} | offset={} | eventId={} | type={}",
                topic, partition, offset, event.getEventId(), event.getType());

        Timer.Sample sample = Timer.start();
        try {
            processingService.process(event);
            acknowledgment.acknowledge();
            processedCounter.increment();
            log.info("Notification event processed successfully | eventId={}", event.getEventId());
        } catch (Exception e) {
            errorCounter.increment();
            log.error("Error processing notification event | eventId={} | error={}",
                    event.getEventId(), e.getMessage(), e);
            // Re-throw so DefaultErrorHandler can retry + DLT
            throw e;
        } finally {
            sample.stop(processingTimer);
            MDC.clear();
        }
    }

    /**
     * Dead Letter Topic consumer — logs and stores failed events for analysis.
     */
    @KafkaListener(
            topics = "${app.kafka.topics.notification-dlt}",
            groupId = "${spring.kafka.consumer.group-id}-dlt",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeDeadLetter(
            ConsumerRecord<String, NotificationEvent> record,
            Acknowledgment acknowledgment) {

        NotificationEvent event = record.value();
        log.error("DLT: Notification event permanently failed | eventId={} | userId={} | type={} | offset={}",
                event != null ? event.getEventId() : "null",
                event != null ? event.getTargetUserId() : "null",
                event != null ? event.getType() : "null",
                record.offset());

        // TODO: persist to DB for manual reprocessing / alert ops team
        acknowledgment.acknowledge();
    }
}
