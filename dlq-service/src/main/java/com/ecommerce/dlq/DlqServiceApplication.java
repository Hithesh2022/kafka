package com.ecommerce.dlq;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class DlqServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(DlqServiceApplication.class, args);
    }
}
