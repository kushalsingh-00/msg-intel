package com.example.msgintel;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 3, topics = {"messages.inbound", "messages.inbound.dlt"})
class ConsumerTest {
    @org.springframework.test.context.bean.override.mockito.MockitoBean
    org.springframework.ai.vectorstore.VectorStore vectorStore;

    @Autowired KafkaTemplate<String, MessageEvent> kafka;
    @Autowired MessageRepository repository;
    @Autowired EmbeddedKafkaBroker broker;

    @Test
    void storesDuplicateOnceAndDeadLettersBadMessage() throws Exception {
        var good = new MessageEvent("good-1", "alice", "bob", "hi", Instant.now());
        var bad = new MessageEvent("bad-1", "alice", "bob", null, Instant.now());
        kafka.send("messages.inbound", "alice", good).get();
        kafka.send("messages.inbound", "alice", good).get();
        kafka.send("messages.inbound", "alice", bad).get();

        Map<String, Object> props = KafkaTestUtils.consumerProps("dlt-test", "true", broker);
        props.put("auto.offset.reset", "earliest");
        try (var consumer = new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(consumer, "messages.inbound.dlt");
            var record = KafkaTestUtils.getSingleRecord(consumer, "messages.inbound.dlt", Duration.ofSeconds(30));
            assertThat(record.value()).contains("bad-1");
        }
        assertThat(repository.count()).isEqualTo(1);
    }
}
