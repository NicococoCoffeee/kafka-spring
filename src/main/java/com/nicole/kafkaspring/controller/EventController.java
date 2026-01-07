package com.nicole.kafkaspring.controller;


/**
 * @COPYRIGHT (C) 2025 Schenker AG
 * <p>
 * All rights reserved
 */

import com.nicole.kafkaspring.entity.ForkliftEvent;
import com.nicole.kafkaspring.service.DigitalTwinService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Created by JXINQIAN on 12/25/2025.
 */
@RestController
@RequestMapping("/api/events")
public class EventController {

    @Autowired
    private DigitalTwinService digitalTwinService;

    @PostMapping("/forklift")
    public String receive(@RequestBody ForkliftEvent event) {
        event.setTimestamp(System.currentTimeMillis());
        digitalTwinService.sendEvent(event);
        return "Event Sent to Kafka";
    }

    @GetMapping("/test")
    public String test() {
        return "test";
    }

    @GetMapping("/forklifts")
    public Map<String, Object> getShadows() {
        return digitalTwinService.getAllShadowsFromRedis();
    }

    @GetMapping("/shadows/{id}")
    public ForkliftEvent getShadows(@PathVariable String id) {
        return digitalTwinService.getShadow(id);
    }
}
