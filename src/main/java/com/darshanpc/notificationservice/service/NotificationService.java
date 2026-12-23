package com.darshanpc.notificationservice.service;

import com.darshanpc.notificationservice.model.NotificationEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final JavaMailSender mailSender;
    private final SentEmailLog sentEmails;

    @Value("${app.mail.from}")
    private String from;

    /**
     * Emails both sides. Mail errors are thrown so Kafka retries the event; whichever email
     * already went out is skipped on the retry.
     */
    public void sendPaymentNotification(NotificationEvent event) {
        String noun = event.isRefund() ? "Refund" : "Payment";
        String details = "Transaction ID: " + event.getId() + "\n" + "Status: " + event.getStatus();
        String amount = event.getAmount().stripTrailingZeros().toPlainString();

        sendOnce(event.getId() + ":sender", event.getSenderEmail(),
                noun + " Sent - " + event.getReceiverEmail(),
                "Your " + noun.toLowerCase() + " of " + amount + " has been sent successfully.\n" + details);

        sendOnce(event.getId() + ":receiver", event.getReceiverEmail(),
                noun + " Received - " + event.getSenderEmail(),
                "You have received a " + noun.toLowerCase() + " of " + amount + ".\n" + details);

        log.info("Notifications sent for transaction: {}", event.getId());
    }

    private void sendOnce(String key, String to, String subject, String body) {
        if (sentEmails.alreadySent(key)) {
            return;
        }
        SimpleMailMessage message = new SimpleMailMessage();
        message.setFrom(from);
        message.setTo(to);
        message.setSubject(subject);
        message.setText(body);
        mailSender.send(message);
        sentEmails.markSent(key);
    }
}
