package com.enterprise.producer.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationEvent {

    @Builder.Default
    private String eventId = UUID.randomUUID().toString();

    @NotNull
    private NotificationType type;

    @NotBlank
    private String targetUserId;

    private String targetDeviceToken;   // FCM device token (nullable = send to topic)
    private String targetTopic;         // FCM topic (nullable = send to device)

    @NotBlank
    private String title;

    @NotBlank
    private String body;

    private String imageUrl;

    private Map<String, String> data;   // custom payload

    @Builder.Default
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp = Instant.now();

    private String correlationId;

    private Integer priority;           // 1=HIGH, 0=NORMAL

    public enum NotificationType {
        PUSH_NOTIFICATION,
        TOPIC_BROADCAST,
        MULTICAST
    }
}
