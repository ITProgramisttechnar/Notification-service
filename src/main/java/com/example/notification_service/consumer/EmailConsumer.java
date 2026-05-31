package com.example.notification_service.consumer;

import com.example.notification_service.model.EmailInbox;
import com.example.notification_service.repository.EmailRepository;
import com.example.notification_service.repository.SmsRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Component
@RequiredArgsConstructor
public class EmailConsumer {

    private final EmailRepository emailRepository;

    @KafkaListener(topics = "email-events")
    @Transactional
    public void consumeEmail(ConsumerRecord<String, String> record) {
        String key = record.key();
        String value = record.value();
        log.debug("Получено сообщение из email-events: key={}, value={}", key, value);

        if(emailRepository.existsByKeyAndValue(key, value)) {
            log.warn("Дубликат сообщения email. Key={}, value={}", key, value);
            return;
        }

        EmailInbox email = EmailInbox.builder()
                .key(key)
                .value(value)
                .topic(record.topic())
                .processed(false)
                .attempt(1)
                .build();

        emailRepository.save(email);
        log.info("Сохранено email сообщение. Key={}, value={}", key, value);
    }
}
