package com.example.msgintel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.Map;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@AutoConfigureMockMvc
@org.springframework.test.context.ActiveProfiles("test")
@EmbeddedKafka(partitions = 3, topics = "messages.inbound")
class MessageApiTest {
    @org.springframework.test.context.bean.override.mockito.MockitoBean
    org.springframework.ai.vectorstore.VectorStore vectorStore;

    @Autowired MockMvc mvc;
    @Autowired EmbeddedKafkaBroker broker;

    @Test
    void publishesValidMessage() throws Exception {
        mvc.perform(post("/api/messages").contentType(MediaType.APPLICATION_JSON)
                .content("{\"sender\":\"alice\",\"recipient\":\"bob\",\"body\":\"hi\"}"))
                .andExpect(status().isAccepted());
        Map<String, Object> props = KafkaTestUtils.consumerProps("t", "true", broker);
        props.put("auto.offset.reset", "earliest");
        try (var consumer = new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(consumer, "messages.inbound");
            var record = KafkaTestUtils.getSingleRecord(consumer, "messages.inbound", Duration.ofSeconds(10));
            assertThat(record.key()).isEqualTo("alice");
            assertThat(record.value()).contains("\"body\":\"hi\"");
        }
    }

    @Test
    void rejectsBlankBody() throws Exception {
        mvc.perform(post("/api/messages").contentType(MediaType.APPLICATION_JSON)
                .content("{\"sender\":\"alice\",\"recipient\":\"bob\",\"body\":\"\"}"))
                .andExpect(status().isBadRequest());
    }
}
