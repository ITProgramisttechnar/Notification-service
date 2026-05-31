package com.example.notification_service.consumer;

import com.example.notification_service.model.PushInbox;
import com.example.notification_service.repository.PushRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Component
@RequiredArgsConstructor
public class PushConsumer {

    private final PushRepository pushRepository;

    @KafkaListener(topics = "push-events")
    @Transactional
    public void consumePush(ConsumerRecord<String, String> record) {
        String key = record.key();
        String value = record.value();
        log.info("Получено сообщение из push-events. Key={}, value={}", key, value);

        if(pushRepository.existsByKeyAndValue(key,value)) {
            log.warn("Дубликат сообщения push. Key={}, value={}", key, value);
            return;
        }

        PushInbox push = PushInbox.builder()
                .key(key)
                .value(value)
                .topic(record.topic())
                .processed(false)
                .attempt(1)
                .build();

        pushRepository.save(push);
        log.info("Сохранено push сообщение. Key={}, value={}", key, value);
    }
}
