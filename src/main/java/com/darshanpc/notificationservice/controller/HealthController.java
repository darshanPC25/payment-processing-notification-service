package com.darshanpc.notificationservice.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequiredArgsConstructor
public class HealthController {
    private final KafkaListenerEndpointRegistry listeners;

    /** UP once the consumer has been assigned its Kafka partitions. */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        boolean consuming = listeners.getListenerContainers().stream()
                .map(MessageListenerContainer::getAssignedPartitions)
                .allMatch(partitions -> partitions != null && !partitions.isEmpty());
        String status = consuming ? "UP" : "DOWN";
        return ResponseEntity.status(consuming ? 200 : 503).body(Map.of("status", status, "kafkaConsumer", status));
    }
}
