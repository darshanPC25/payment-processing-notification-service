package com.darshanpc.notificationservice.service;

import com.darshanpc.notificationservice.model.NotificationEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final JavaMailSender mailSender;

    public void sendPaymentNotification(NotificationEvent event) {
        try {
//             Notify sender
            sendEmail(
                    event.getSenderEmail(),
                    "Payment Sent - " + event.getReceiverEmail(),
                    "Your payment of " + event.getAmount() + " has been sent successfully.\n" +
                            "Transaction ID: " + event.getId() + "\n" +
                            "Status: " + event.getStatus()
            );

//             Notify receiver
            sendEmail(
                    event.getReceiverEmail(),
                    "Payment Received - " + event.getSenderEmail(),
                    "You have received a payment of " + event.getAmount() + ".\n" +
                            "Transaction ID: " + event.getId() + "\n" +
                            "Status: " + event.getStatus()
            );

            log.info("Notifications sent for transaction: {}", event.getId());

        } catch (Exception e) {
            log.error("Failed to send notification for transaction: {}", event.getId(), e);
        }
    }

    private void sendEmail(String to, String subject, String body){
        SimpleMailMessage message = new SimpleMailMessage();
        message.setTo(to);
        message.setSubject(subject);
        message.setText(body);
        message.setFrom("noreply@darshanpc.com");
        mailSender.send(message);
    }
}
