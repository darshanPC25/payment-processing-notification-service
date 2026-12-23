package com.darshanpc.notificationservice;

import com.darshanpc.notificationservice.config.KafkaErrorConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "app.retry.initial-interval-ms=50",
        "app.retry.max-elapsed-ms=400"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = {"payment-events", KafkaErrorConfig.DEAD_LETTER_TOPIC})
class NotificationServiceApplicationTests {

    private static final Duration WAIT = Duration.ofSeconds(15);

    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired MockMvc mvc;
    @MockitoBean JavaMailSender mailSender;

    private final UUID id = UUID.randomUUID();

    @BeforeEach
    void resetMail() {
        reset(mailSender);
    }

    private String event(String type) {
        return """
                {"id":"%s","type":"%s","senderEmail":"a@x.com","receiverEmail":"b@x.com","amount":25.5000,"status":"SUCCESS"}
                """.formatted(id, type);
    }

    private void send(String payload) {
        kafka.send("payment-events", id.toString(), payload);
    }

    private boolean isOnDeadLetterTopic() {
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                KafkaTestUtils.consumerProps(broker, UUID.randomUUID().toString(), true),
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(consumer, KafkaErrorConfig.DEAD_LETTER_TOPIC);
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                    if (id.toString().equals(record.key())) {
                        return true;
                    }
                }
            }
            return false;
        }
    }

    @Test
    void emailsBothSidesAndIgnoresRepeats() {
        send(event("PAYMENT"));
        send(event("PAYMENT"));
        ArgumentCaptor<SimpleMailMessage> mails = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender, after(3000).times(2)).send(any(SimpleMailMessage.class));
        verify(mailSender, times(2)).send(mails.capture());
        assertThat(mails.getAllValues()).extracting(SimpleMailMessage::getSubject)
                .containsExactly("Payment Sent - b@x.com", "Payment Received - a@x.com");
        assertThat(mails.getAllValues().get(0).getText()).contains("25.5 has been sent", id.toString());
    }

    @Test
    void refundsAreWordedAsRefunds() {
        send(event("REFUND"));
        ArgumentCaptor<SimpleMailMessage> mails = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender, timeout(WAIT.toMillis()).times(2)).send(any(SimpleMailMessage.class));
        verify(mailSender, times(2)).send(mails.capture());
        assertThat(mails.getAllValues().get(1).getSubject()).isEqualTo("Refund Received - a@x.com");
    }

    @Test
    void retryAfterMailFailureDoesNotRepeatTheEmailAlreadySent() {
        doNothing().doThrow(new MailSendException("down")).doNothing().when(mailSender).send(any(SimpleMailMessage.class));
        send(event("PAYMENT"));
        ArgumentCaptor<SimpleMailMessage> mails = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender, timeout(WAIT.toMillis()).times(3)).send(any(SimpleMailMessage.class));
        verify(mailSender, times(3)).send(mails.capture());
        assertThat(mails.getAllValues()).extracting(m -> m.getTo()[0]).containsExactly("a@x.com", "b@x.com", "b@x.com");
    }

    @Test
    void eventIsParkedWhenMailStaysDown() {
        doThrow(new MailSendException("down")).when(mailSender).send(any(SimpleMailMessage.class));
        send(event("PAYMENT"));
        assertThat(isOnDeadLetterTopic()).isTrue();
        verify(mailSender, atLeast(2)).send(any(SimpleMailMessage.class));
    }

    @Test
    void unreadableEventIsParkedAndDoesNotBlockTheNextOne() {
        send("not json");
        assertThat(isOnDeadLetterTopic()).isTrue();
        send(event("PAYMENT"));
        verify(mailSender, timeout(WAIT.toMillis()).times(2)).send(any(SimpleMailMessage.class));
    }

    @Test
    void onlyHealthIsReachable() throws Exception {
        mvc.perform(get("/health")).andExpect(status().isOk());
        mvc.perform(get("/anything")).andExpect(status().isForbidden());
    }
}
