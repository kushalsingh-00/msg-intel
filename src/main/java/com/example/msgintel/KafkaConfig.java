package com.example.msgintel;

import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {
    static final String DLT = MessageController.TOPIC + ".dlt";

    @Bean
    NewTopic deadLetterTopic() {
        return TopicBuilder.name(DLT).partitions(3).replicas(1).build();
    }

    // unreadable records reach the dead-letter topic as raw bytes, good ones as JSON
    @Bean
    @SuppressWarnings("unchecked")
    DefaultKafkaProducerFactoryCustomizer serializers() {
        Map<Class<?>, Serializer<?>> byType = Map.of(
                byte[].class, new ByteArraySerializer(),
                MessageEvent.class, new JsonSerializer<MessageEvent>());
        return factory -> ((org.springframework.kafka.core.DefaultKafkaProducerFactory<Object, Object>) factory)
                .setValueSerializer((Serializer<Object>) (Serializer<?>) new DelegatingByTypeSerializer(byType));
    }

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(DLT, record.partition()));
        // 1 attempt + 3 retries, 1 second apart; then dead-letter
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3));
    }
}
