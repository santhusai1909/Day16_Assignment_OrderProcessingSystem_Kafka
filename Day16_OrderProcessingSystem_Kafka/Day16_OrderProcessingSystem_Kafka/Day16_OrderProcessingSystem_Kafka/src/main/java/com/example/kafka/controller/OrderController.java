package com.example.kafka.controller;

import com.example.kafka.entity.Order;
import com.example.kafka.service.OrderProducerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/orders")
@CrossOrigin(origins = "*")
public class OrderController {
    
    private static final Logger logger = LoggerFactory.getLogger(OrderController.class);
    
    @Autowired
    private OrderProducerService orderProducerService;
    
    @PostMapping
    public ResponseEntity<Map<String, Object>> createOrder(@Validated @RequestBody Order order) {
        
        Map<String, Object> response = new HashMap<>();
        
        try {
            logger.info("Received order request: {}", order);
            
            // Validate order data
            if (order.getOrderId() == null || order.getOrderId().trim().isEmpty()) {
                response.put("status", "error");
                response.put("message", "Order ID cannot be empty");
                return ResponseEntity.badRequest().body(response);
            }
            
            if (order.getCustomerName() == null || order.getCustomerName().trim().isEmpty()) {
                response.put("status", "error");
                response.put("message", "Customer name cannot be empty");
                return ResponseEntity.badRequest().body(response);
            }
            
            if (order.getQuantity() <= 0) {
                response.put("status", "error");
                response.put("message", "Quantity must be greater than 0");
                return ResponseEntity.badRequest().body(response);
            }
            
            if (order.getPrice() <= 0) {
                response.put("status", "error");
                response.put("message", "Price must be greater than 0");
                return ResponseEntity.badRequest().body(response);
            }
            
            // Send order to Kafka topic
            orderProducerService.sendOrder(order);
            
            // Prepare success response
            response.put("status", "success");
            response.put("message", "Order sent to processing queue successfully");
            response.put("orderId", order.getOrderId());
            response.put("customerName", order.getCustomerName());
            response.put("totalAmount", order.getPrice() * order.getQuantity());
            
            logger.info("Order {} sent to Kafka topic successfully", order.getOrderId());
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            logger.error("Error processing order request: {}", e.getMessage(), e);
            
            response.put("status", "error");
            response.put("message", "Failed to process order: " + e.getMessage());
            response.put("orderId", order != null ? order.getOrderId() : null);
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
        }
    }
    
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> healthCheck() {
        Map<String, String> response = new HashMap<>();
        response.put("status", "UP");
        response.put("service", "Order Service");
        response.put("timestamp", java.time.LocalDateTime.now().toString());
        return ResponseEntity.ok(response);
    }
}