package com.nicole.kafkaspring.entity;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Created by JXINQIAN on 12/25/2025.
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ForkliftEvent {
    private String forkliftId; // 叉车ID，作为 Kafka Key
    private double x;
    private double y;
    private String status;     // MOVING, IDLE, ERROR
    private long timestamp;
}
