package com.example.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class Day16OrderProcessingSystemKafkaApplication {

	public static void main(String[] args) {
		SpringApplication.run(Assignment1Day16OrderProcessingSystemKafkaApplication.class, args);
		System.out.println("=================================");
        System.out.println("Kafka Order Processing Service Started!");
        System.out.println("API Endpoint: http://localhost:8080/api/orders");
        System.out.println("Health Check: http://localhost:8080/api/orders/health");
        System.out.println("=================================");
	}

}
