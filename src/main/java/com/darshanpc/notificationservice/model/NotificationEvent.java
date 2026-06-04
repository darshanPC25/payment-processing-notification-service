package com.darshanpc.notificationservice.model;

import lombok.Data;

import java.math.BigDecimal;
import java.util.UUID;

@Data
public class NotificationEvent {

    private UUID id;
    private UUID senderId;
    private UUID receiverId;
    private String senderEmail;
    private String receiverEmail;
    private BigDecimal amount;
    private String status;
    private String idempotencyKey;
}
