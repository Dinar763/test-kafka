package com.example.testkafka.service;

import com.example.testkafka.dto.UserMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaProcessorService {

    private final KafkaTemplate<String, UserMessage> kafkaTemplate;

    private static final String OUTPUT_TOPIC = "output-topic";

    @KafkaListener(topics = "input-topic", groupId = "processor-group")
    public void processMessage(@Payload UserMessage message) {
        try {
            log.info("Получено сообщение из input-topic: {}", message);

            String originalUserId = message.getUserId();
            String newUserId = originalUserId + "123";

            UserMessage outputMessage = new UserMessage(
                    newUserId,
                    message.getTimestamp(),
                    message.getAction()
            );

            kafkaTemplate.send(OUTPUT_TOPIC, newUserId, outputMessage);

            log.info("Сообщение обработано. userId изменён с {} на {}", originalUserId, newUserId);

        } catch (Exception e) {
            log.error("Ошибка при обработке сообщения: {}", message, e);
        }
    }
}