package com.enterprise.notification.service;

import com.enterprise.notification.dto.NotificationEvent;
import com.enterprise.notification.firebase.FirebaseNotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationProcessingService {

    private final FirebaseNotificationService firebaseNotificationService;

    public void process(NotificationEvent event) {
        validateEvent(event);

        log.debug("Processing notification | eventId={} | type={}", event.getEventId(), event.getType());

        switch (event.getType()) {
            case PUSH_NOTIFICATION -> handlePushNotification(event);
            case TOPIC_BROADCAST   -> handleTopicBroadcast(event);
            case MULTICAST         -> handleMulticast(event);
            default -> throw new IllegalArgumentException(
                    "Unknown notification type: " + event.getType());
        }
    }

    private void handlePushNotification(NotificationEvent event) {
        if (event.getTargetDeviceToken() == null || event.getTargetDeviceToken().isBlank()) {
            throw new IllegalArgumentException(
                    "PUSH_NOTIFICATION requires targetDeviceToken | eventId=" + event.getEventId());
        }
        firebaseNotificationService.sendToDevice(event);
    }

    private void handleTopicBroadcast(NotificationEvent event) {
        if (event.getTargetTopic() == null || event.getTargetTopic().isBlank()) {
            throw new IllegalArgumentException(
                    "TOPIC_BROADCAST requires targetTopic | eventId=" + event.getEventId());
        }
        firebaseNotificationService.sendToTopic(event);
    }

    private void handleMulticast(NotificationEvent event) {
        if (event.getTargetDeviceToken() == null || event.getTargetDeviceToken().isBlank()) {
            throw new IllegalArgumentException(
                    "MULTICAST requires at least one device token | eventId=" + event.getEventId());
        }
        firebaseNotificationService.sendMulticast(event);
    }

    private void validateEvent(NotificationEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("NotificationEvent must not be null");
        }
        if (event.getTitle() == null || event.getTitle().isBlank()) {
            throw new IllegalArgumentException("Notification title must not be blank | eventId=" + event.getEventId());
        }
        if (event.getBody() == null || event.getBody().isBlank()) {
            throw new IllegalArgumentException("Notification body must not be blank | eventId=" + event.getEventId());
        }
        if (event.getType() == null) {
            throw new IllegalArgumentException("Notification type must not be null | eventId=" + event.getEventId());
        }
    }
}
