package com.example.outboxdemo;

import com.example.outboxdemo.outbox.OutboxDispatcherProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(OutboxDispatcherProperties.class)
public class OutboxDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(OutboxDemoApplication.class, args);
    }
}
