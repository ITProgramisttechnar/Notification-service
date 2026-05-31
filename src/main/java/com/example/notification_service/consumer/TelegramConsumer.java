package com.example.notification_service.consumer;

import com.example.notification_service.model.TelegramInbox;
import com.example.notification_service.repository.TelegramRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Component
@RequiredArgsConstructor
public class TelegramConsumer {

    private final TelegramRepository telegramRepository;

    @KafkaListener(topics = "telegram-events")
    @Transactional
    public void consumeTelegram(ConsumerRecord<String, String> record) {
        String key = record.key();
        String value = record.value();
        log.info("Получено сообщение из telegram-events. Key={}, value={}", key, value);

        if(telegramRepository.existsByKeyAndValue(key, value)) {
            log.warn("Дубликат сообщения telegram. Key={}, value={}", key, value);
            return;
        }

        TelegramInbox telegram = TelegramInbox.builder()
                .key(key)
                .value(value)
                .topic(record.topic())
                .processed(false)
                .attempt(1)
                .build();

        telegramRepository.save(telegram);
        log.info("Сохранено telegram сообщение. Key={}, value={}", key, value);
    }
}
