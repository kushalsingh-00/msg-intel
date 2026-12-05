package com.example.msgintel;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
public class MsgIntelApplication {
    public static void main(String[] args) {
        SpringApplication.run(MsgIntelApplication.class, args);
    }

    @Bean
    NewTopic messagesTopic() {
        return TopicBuilder.name(MessageController.TOPIC).partitions(3).replicas(1).build();
    }
}
