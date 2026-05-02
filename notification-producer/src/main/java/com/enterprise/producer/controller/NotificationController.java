package com.enterprise.producer.controller;

import com.enterprise.producer.dto.ApiResponse;
import com.enterprise.producer.dto.NotificationRequest;
import com.enterprise.producer.service.NotificationProducerService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.concurrent.CompletableFuture;

@Slf4j
@RestController
@RequestMapping("/v1/notifications")
@RequiredArgsConstructor
public class NotificationController {

    private final NotificationProducerService producerService;

    /**
     * Async endpoint — returns 202 Accepted immediately.
     * Best practice for Kafka fire-and-forget flows.
     */
    @PostMapping("/send")
    public CompletableFuture<ResponseEntity<ApiResponse<String>>> sendNotification(
            @Valid @RequestBody NotificationRequest request) {

        log.info("Received notification request for userId={}", request.getTargetUserId());

        return producerService.publishNotification(request)
                .thenApply(correlationId -> ResponseEntity
                        .accepted()
                        .<ApiResponse<String>>body(
                                ApiResponse.ok("Notification queued", correlationId)))
                .exceptionally(ex -> ResponseEntity
                        .status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .body(ApiResponse.error("Failed to queue notification: " + ex.getMessage(),
                                "KAFKA_PUBLISH_ERROR")));
    }

    /**
     * Sync endpoint — waits for Kafka ACK before responding.
     * Use when caller needs guaranteed delivery confirmation.
     */
    @PostMapping("/send-sync")
    public ResponseEntity<ApiResponse<String>> sendNotificationSync(
            @Valid @RequestBody NotificationRequest request) {

        log.info("Received sync notification request for userId={}", request.getTargetUserId());

        String correlationId = producerService.publishNotificationSync(request);
        return ResponseEntity.accepted()
                .body(ApiResponse.ok("Notification queued (sync)", correlationId));
    }

    @GetMapping("/health")
    public ResponseEntity<ApiResponse<String>> health() {
        return ResponseEntity.ok(ApiResponse.ok("Producer service is running", "OK"));
    }
}
