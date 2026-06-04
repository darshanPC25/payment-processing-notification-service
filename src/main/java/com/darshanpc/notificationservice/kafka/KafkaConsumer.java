package com.darshanpc.notificationservice.kafka;

import com.darshanpc.notificationservice.model.NotificationEvent;
import com.darshanpc.notificationservice.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaConsumer {

    private final NotificationService notificationService;

    @KafkaListener(topics = "payment-events", groupId = "notification-group")
    public void consume(NotificationEvent event) {
        log.info("Received payment event for transaction: {}", event.getId());
        notificationService.sendPaymentNotification(event);
    }
}
