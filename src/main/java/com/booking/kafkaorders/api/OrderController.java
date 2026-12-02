package com.booking.kafkaorders.api;

import com.booking.kafkaorders.messaging.OrderProducer;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/orders")
public class OrderController {
    private final OrderProducer producer;

    public OrderController(OrderProducer producer) {
        this.producer = producer;
    }

    @PostMapping("/{message}")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public String createOrder(@Valid @PathVariable String message) {
        for (int i = 0; i < 100; i++) {
            producer.publish(message);
        }
       return "Message created successfully";
    }
}
