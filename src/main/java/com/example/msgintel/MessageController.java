package com.example.msgintel;

import jakarta.validation.Valid;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/messages")
public class MessageController {
    static final String TOPIC = "messages.inbound";
    private final KafkaTemplate<String, MessageEvent> kafka;

    private final MessageRepository repository;

    public MessageController(KafkaTemplate<String, MessageEvent> kafka, MessageRepository repository) {
        this.kafka = kafka;
        this.repository = repository;
    }

    @GetMapping("/{id}")
    public StoredMessage get(@PathVariable("id") String id) {
        return repository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, String> publish(@Valid @RequestBody MessageRequest req) {
        var event = new MessageEvent(UUID.randomUUID().toString(),
                req.sender(), req.recipient(), req.body(), Instant.now());
        try {
            // keyed by sender: one sender's messages stay ordered within a partition
            kafka.send(TOPIC, event.sender(), event).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Interrupted");
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Could not publish message");
        }
        return Map.of("id", event.id());
    }
}
