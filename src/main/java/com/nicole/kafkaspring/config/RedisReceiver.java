package com.nicole.kafkaspring.config;


/**
 * @COPYRIGHT (C) 2025 Schenker AG
 * <p>
 * All rights reserved
 */

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Created by JXINQIAN on 12/28/2025.
 */
@Component
class RedisReceiver {
    @Autowired
    private ForkliftWebSocketHandler webSocketHandler;

    public void receiveMessage(Object message) {
        // 只要 Redis 频道里有动静，不管这个 Kafka 消息是谁消费的，
        // 所有的实例都会跑到这里，并推给连在自己身上的网页
        webSocketHandler.sendMessageToWeb(message);
    }
}
