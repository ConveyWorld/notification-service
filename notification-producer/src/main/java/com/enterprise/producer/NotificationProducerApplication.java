package com.enterprise.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class NotificationProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationProducerApplication.class, args);
    }
}
