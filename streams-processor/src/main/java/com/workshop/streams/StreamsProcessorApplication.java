package com.workshop.streams;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication
@EnableKafkaStreams
public class StreamsProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(StreamsProcessorApplication.class, args);
    }
}