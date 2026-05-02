package com.enterprise.producer.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationRequest {

    @NotBlank(message = "targetUserId must not be blank")
    private String targetUserId;

    private String targetDeviceToken;

    private String targetTopic;

    @NotBlank(message = "title must not be blank")
    private String title;

    @NotBlank(message = "body must not be blank")
    private String body;

    private String imageUrl;

    private Map<String, String> data;

    @NotNull(message = "type must not be null")
    private NotificationEvent.NotificationType type;

    @Builder.Default
    private Integer priority = 1;
}
