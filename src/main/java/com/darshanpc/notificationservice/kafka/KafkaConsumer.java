package com.darshanpc.notificationservice.kafka;

import com.darshanpc.notificationservice.model.NotificationEvent;
import com.darshanpc.notificationservice.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaConsumer {

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "payment-events")
    public void consume(String payload) {
        NotificationEvent event = parse(payload);
        log.info("Received payment event for transaction: {}", event.getId());
        notificationService.sendPaymentNotification(event);
    }

    private NotificationEvent parse(String payload) {
        NotificationEvent event;
        try {
            event = objectMapper.readValue(payload, NotificationEvent.class);
        } catch (JacksonException e) {
            throw new InvalidEventException("Payment event is not valid JSON", e);
        }
        if (event == null || event.getId() == null || event.getAmount() == null
                || event.getSenderEmail() == null || event.getReceiverEmail() == null) {
            throw new InvalidEventException("Payment event is missing required fields", null);
        }
        return event;
    }
}
