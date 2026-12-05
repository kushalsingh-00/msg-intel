package com.example.msgintel;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageConsumer {
    private final MessageRepository repository;

    public MessageConsumer(MessageRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(topics = MessageController.TOPIC)
    public void consume(MessageEvent event) {
        // Kafka can deliver a message more than once, so skip IDs already stored
        if (repository.existsById(event.id())) {
            return;
        }
        repository.save(new StoredMessage(event));
    }
}
