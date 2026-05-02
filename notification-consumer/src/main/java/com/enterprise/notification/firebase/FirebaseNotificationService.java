package com.enterprise.notification.firebase;

import com.enterprise.notification.dto.NotificationEvent;
import com.enterprise.notification.exception.FirebaseException;
import com.google.firebase.messaging.*;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.Map;

@Slf4j
@Service
public class FirebaseNotificationService {

    private final FirebaseMessaging firebaseMessaging;
    private final Counter fcmSuccessCounter;
    private final Counter fcmFailureCounter;

    public FirebaseNotificationService(
            FirebaseMessaging firebaseMessaging,
            MeterRegistry meterRegistry) {
        this.firebaseMessaging = firebaseMessaging;
        this.fcmSuccessCounter = Counter.builder("fcm.messages.success")
                .description("FCM messages sent successfully")
                .register(meterRegistry);
        this.fcmFailureCounter = Counter.builder("fcm.messages.failure")
                .description("FCM messages failed")
                .register(meterRegistry);
    }

    @Retry(name = "firebase")
    @CircuitBreaker(name = "firebase", fallbackMethod = "sendFallback")
    public String sendToDevice(NotificationEvent event) {
        log.debug("Sending FCM push notification | eventId={} | deviceToken={}",
                event.getEventId(), maskToken(event.getTargetDeviceToken()));

        Message message = buildDeviceMessage(event);

        try {
            String messageId = firebaseMessaging.send(message);
            fcmSuccessCounter.increment();
            log.info("FCM push sent successfully | eventId={} | messageId={}",
                    event.getEventId(), messageId);
            return messageId;
        } catch (FirebaseMessagingException e) {
            fcmFailureCounter.increment();
            log.error("FCM send to device failed | eventId={} | errorCode={} | message={}",
                    event.getEventId(), e.getMessagingErrorCode(), e.getMessage());
            throw new FirebaseException("FCM device send failed: " + e.getMessage(), e);
        }
    }

    @Retry(name = "firebase")
    @CircuitBreaker(name = "firebase", fallbackMethod = "sendTopicFallback")
    public String sendToTopic(NotificationEvent event) {
        log.debug("Sending FCM topic broadcast | eventId={} | topic={}",
                event.getEventId(), event.getTargetTopic());

        Message message = buildTopicMessage(event);

        try {
            String messageId = firebaseMessaging.send(message);
            fcmSuccessCounter.increment();
            log.info("FCM topic broadcast sent | eventId={} | topic={} | messageId={}",
                    event.getEventId(), event.getTargetTopic(), messageId);
            return messageId;
        } catch (FirebaseMessagingException e) {
            fcmFailureCounter.increment();
            log.error("FCM topic send failed | eventId={} | topic={} | error={}",
                    event.getEventId(), event.getTargetTopic(), e.getMessage());
            throw new FirebaseException("FCM topic send failed: " + e.getMessage(), e);
        }
    }

    @Retry(name = "firebase")
    @CircuitBreaker(name = "firebase", fallbackMethod = "sendMulticastFallback")
    public BatchResponse sendMulticast(NotificationEvent event) {
        log.debug("Sending FCM multicast | eventId={}", event.getEventId());

        // For multicast you'd normally have a list of tokens — here we wrap single token
        MulticastMessage message = MulticastMessage.builder()
                .addToken(event.getTargetDeviceToken())
                .setNotification(buildNotification(event))
                .setAndroidConfig(buildAndroidConfig(event))
                .setApnsConfig(buildApnsConfig(event))
                .putAllData(event.getData() != null ? event.getData() : Map.of())
                .build();

        try {
            BatchResponse response = firebaseMessaging.sendEachForMulticast(message);
            fcmSuccessCounter.increment(response.getSuccessCount());
            fcmFailureCounter.increment(response.getFailureCount());
            log.info("FCM multicast sent | eventId={} | success={} | failure={}",
                    event.getEventId(), response.getSuccessCount(), response.getFailureCount());
            return response;
        } catch (FirebaseMessagingException e) {
            fcmFailureCounter.increment();
            throw new FirebaseException("FCM multicast failed: " + e.getMessage(), e);
        }
    }

    // ─── Fallback methods ──────────────────────────────────────────────────────

    public String sendFallback(NotificationEvent event, Throwable t) {
        log.warn("Firebase circuit open — device notification dropped | eventId={} | reason={}",
                event.getEventId(), t.getMessage());
        // TODO: push to fallback queue / SMS / in-app notification
        return "FALLBACK_TRIGGERED";
    }

    public String sendTopicFallback(NotificationEvent event, Throwable t) {
        log.warn("Firebase circuit open — topic broadcast dropped | eventId={} | reason={}",
                event.getEventId(), t.getMessage());
        return "FALLBACK_TRIGGERED";
    }

    public BatchResponse sendMulticastFallback(NotificationEvent event, Throwable t) {
        log.warn("Firebase circuit open — multicast dropped | eventId={} | reason={}",
                event.getEventId(), t.getMessage());
        return null;
    }

    // ─── Message builders ──────────────────────────────────────────────────────

    private Message buildDeviceMessage(NotificationEvent event) {
        Message.Builder builder = Message.builder()
                .setToken(event.getTargetDeviceToken())
                .setNotification(buildNotification(event))
                .setAndroidConfig(buildAndroidConfig(event))
                .setApnsConfig(buildApnsConfig(event));

        if (event.getData() != null) {
            builder.putAllData(event.getData());
        }
        return builder.build();
    }

    private Message buildTopicMessage(NotificationEvent event) {
        Message.Builder builder = Message.builder()
                .setTopic(event.getTargetTopic())
                .setNotification(buildNotification(event))
                .setAndroidConfig(buildAndroidConfig(event))
                .setApnsConfig(buildApnsConfig(event));

        if (event.getData() != null) {
            builder.putAllData(event.getData());
        }
        return builder.build();
    }

    private Notification buildNotification(NotificationEvent event) {
        Notification.Builder builder = Notification.builder()
                .setTitle(event.getTitle())
                .setBody(event.getBody());

        if (event.getImageUrl() != null) {
            builder.setImage(event.getImageUrl());
        }
        return builder.build();
    }

    private AndroidConfig buildAndroidConfig(NotificationEvent event) {
        AndroidNotification.Builder notifBuilder = AndroidNotification.builder()
                .setTitle(event.getTitle())
                .setBody(event.getBody())
                .setSound("default");

        if (event.getImageUrl() != null) {
            notifBuilder.setImage(event.getImageUrl());
        }

        AndroidConfig.Priority priority = (event.getPriority() != null && event.getPriority() == 1)
                ? AndroidConfig.Priority.HIGH
                : AndroidConfig.Priority.NORMAL;

        return AndroidConfig.builder()
                .setPriority(priority)
                .setNotification(notifBuilder.build())
                .build();
    }

    private ApnsConfig buildApnsConfig(NotificationEvent event) {
        return ApnsConfig.builder()
                .setAps(Aps.builder()
                        .setAlert(ApsAlert.builder()
                                .setTitle(event.getTitle())
                                .setBody(event.getBody())
                                .build())
                        .setSound("default")
                        .setBadge(1)
                        .build())
                .build();
    }

    private String maskToken(String token) {
        if (token == null || token.length() < 8) return "****";
        return token.substring(0, 4) + "****" + token.substring(token.length() - 4);
    }
}
