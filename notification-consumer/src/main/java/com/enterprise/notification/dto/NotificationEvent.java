package com.enterprise.notification.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class NotificationEvent {

    private String eventId;
    private NotificationType type;
    private String targetUserId;
    private String targetDeviceToken;
    private String targetTopic;
    private String title;
    private String body;
    private String imageUrl;
    private Map<String, String> data;

    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;

    private String correlationId;
    private Integer priority;

    public enum NotificationType {
        PUSH_NOTIFICATION,
        TOPIC_BROADCAST,
        MULTICAST
    }
}
