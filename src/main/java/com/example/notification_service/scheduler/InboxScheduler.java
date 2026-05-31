package com.example.notification_service.scheduler;

import com.example.notification_service.model.InboxEntity;
import com.example.notification_service.repository.AbstractRepository;
import com.example.notification_service.repository.EmailRepository;
import com.example.notification_service.repository.PushRepository;
import com.example.notification_service.repository.SmsRepository;
import com.example.notification_service.repository.TelegramRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public  class InboxScheduler {

    private final SmsRepository smsRepository;
    private final EmailRepository emailRepository;
    private final PushRepository pushRepository;
    private final TelegramRepository telegramRepository;

    @Value("${inbox.batch-size}")
    protected int batchSize;

    @Scheduled(fixedDelayString = "${inbox.delay-ms}")
    @Transactional
    public void processSms() {
        processRepository(smsRepository, "Sms");
    }

    @Scheduled(fixedDelayString = "${inbox.delay-ms}")
    @Transactional
    public void processEmail() {
        processRepository(emailRepository, "Email");
    }

    @Scheduled(fixedDelayString = "${inbox.delay-ms}")
    @Transactional
    public void processPush() {
        processRepository(pushRepository, "Push");
    }

    @Scheduled(fixedDelayString = "${inbox.delay-ms}")
    @Transactional
    public void processTelegram() {
        processRepository(telegramRepository, "Telegram");
    }

    private <T extends InboxEntity> void processRepository(
            AbstractRepository<T> repository, String typeName) {

        List<T> messages = repository.findByProcessedFalseOrderByCreatedAtAsc(PageRequest.of(0, batchSize));

        if(messages.isEmpty()) {
            return;
        }

        log.info("Найдено {} {} сообщений для обработки", messages.size(), typeName);

        for(T message : messages) {
            try {
                log.info("Обработано {} событие. Key: {}, Payload: {}, topic: {}",
                        typeName, message.getKey(), message.getValue(), message.getTopic());
                message.setProcessed(true);
            } catch (Exception e) {
                message.setAttempt(message.getAttempt() + 1);
                log.error("Ошибка обработки {} сообщения. Key={}, attempt={}",
                        typeName, message.getKey(), message.getAttempt(), e);
            }
        }

        repository.saveAll(messages);
    }
}
