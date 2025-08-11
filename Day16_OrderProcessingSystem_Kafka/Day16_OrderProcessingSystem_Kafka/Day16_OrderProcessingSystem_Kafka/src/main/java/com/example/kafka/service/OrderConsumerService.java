package com.example.kafka.service;

import com.example.kafka.entity.Order;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumerService {
    
    private static final Logger logger = LoggerFactory.getLogger(OrderConsumerService.class);
    
    @Autowired
    private ObjectMapper objectMapper;
    
    @KafkaListener(topics = "order-topic", groupId = "order-processing-group")
    public void consumeOrder(@Payload String orderJson,
                           @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                           @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                           @Header(KafkaHeaders.OFFSET) long offset,
                           Acknowledgment acknowledgment) {
        
        try {
            logger.info("Received message from topic: {}, partition: {}, offset: {}", 
                       topic, partition, offset);
            
            Order order = objectMapper.readValue(orderJson, Order.class);
            
            processOrder(order);
            
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
                logger.info("Message acknowledged successfully");
            }
            
        } catch (Exception e) {
            logger.error("Error processing order message: {}", e.getMessage(), e);
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
            }
        }
    }
    
    private void processOrder(Order order) {
        logger.info("=== ORDER PROCESSING STARTED ===");
        logger.info("Received Order: {}", order);
        
        try {
            logger.info("Step 1: Validating order details...");
            Thread.sleep(100); 
            logger.info("Step 2: Checking stock for product: {}", order.getProductName());
            Thread.sleep(100);
            
            logger.info("Step 3: Processing payment of ₹{} for customer: {}", 
                       (order.getPrice() * order.getQuantity()), order.getCustomerName());
            Thread.sleep(100);
            
            logger.info("Step 4: Order {} processed successfully!", order.getOrderId());
            
        } catch (InterruptedException e) {
            logger.error("Order processing interrupted: {}", e.getMessage());
            Thread.currentThread().interrupt();
        }
        
        logger.info("=== ORDER PROCESSING COMPLETED ===");
        
        System.out.println("Received Order: " + order);
    }
}