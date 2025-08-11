package com.example.kafka.service;

import com.example.kafka.entity.Order;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderProducerService {
    
    private static final Logger logger = LoggerFactory.getLogger(OrderProducerService.class);
    private static final String TOPIC_NAME = "order-topic";
    
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    
    @Autowired
    private ObjectMapper objectMapper;
    
    public void sendOrder(Order order) {
        try {
            String orderJson = objectMapper.writeValueAsString(order);
            
            logger.info("Sending order to Kafka topic '{}': {}", TOPIC_NAME, order);
            
            CompletableFuture<SendResult<String, String>> future = 
                kafkaTemplate.send(TOPIC_NAME, order.getOrderId(), orderJson);
            
            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    logger.info("Successfully sent order with ID: {} to topic: {} at offset: {}", 
                               order.getOrderId(), TOPIC_NAME, result.getRecordMetadata().offset());
                } else {
                    logger.error("Failed to send order with ID: {} to topic: {}", 
                                order.getOrderId(), TOPIC_NAME, ex);
                }
            });
            
        } catch (Exception e) {
            logger.error("Error converting order to JSON: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to send order to Kafka", e);
        }
    }
}