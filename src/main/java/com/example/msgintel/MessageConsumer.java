package com.example.msgintel;

import java.util.List;
import java.util.Map;
import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageConsumer {
    private final MessageRepository repository;
    private final VectorStore vectorStore;

    public MessageConsumer(MessageRepository repository, VectorStore vectorStore) {
        this.repository = repository;
        this.vectorStore = vectorStore;
    }

    @KafkaListener(topics = MessageController.TOPIC)
    public void consume(MessageEvent event) {
        // Kafka can deliver a message more than once, so store each ID only once
        if (!repository.existsById(event.id())) {
            repository.save(new StoredMessage(event));
        }
        // runs on redelivery too: if embedding failed earlier, the retry completes it.
        // Same document ID means the vector row is overwritten, not duplicated.
        vectorStore.add(List.of(new Document(event.id(), event.body(),
                Map.of("sender", event.sender(), "recipient", event.recipient()))));
    }
}
