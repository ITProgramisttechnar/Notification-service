package com.example.notification_service.consumer;

import com.example.notification_service.model.SmsInbox;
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
public class SmsConsumer {

    private final SmsRepository smsRepository;

    @KafkaListener(topics = "sms-events")
    @Transactional
    public void consumeSms(ConsumerRecord<String, String> record) {
        String key = record.key();
        String value = record.value();
        log.info("Получено сообщение из sms-events. Key={}, value={}", key, value);

        if(smsRepository.existsByKeyAndValue(key, value)) {
            log.warn("Дубликат сообщения sms. Key={}, value={}", key, value);
            return;
        }

        SmsInbox sms = SmsInbox.builder()
                .key(key)
                .value(value)
                .topic(record.topic())
                .processed(false)
                .attempt(1)
                .build();

        smsRepository.save(sms);
        log.info("Сохранено sms сообщение. Key={}, value={}", key, value);
    }
}
