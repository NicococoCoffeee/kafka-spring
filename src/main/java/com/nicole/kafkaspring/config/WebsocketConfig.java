package com.nicole.kafkaspring.config;


/**
 * @COPYRIGHT (C) 2025 Schenker AG
 * <p>
 * All rights reserved
 */

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

/**
 * Created by JXINQIAN on 12/28/2025.
 */
@Configuration
@EnableWebSocket
public class WebsocketConfig implements WebSocketConfigurer {

    @Autowired
    private ForkliftWebSocketHandler forkliftWebSocketHandler;

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        // 注册一个端点，前端通过 ws://localhost:8081/ws/forklift 连过来
        //如果你的两个页面都连到了 8082（如你日志所示，exec-2 和 exec-4 都是 8082 的线程），那么 8082 的 sessions 长度确实是 2。但如果这时候 Kafka 的消息被 8081 消费了，8081 会去它自己的 sessions 列表里找人，结果发现是 0，所以它“广播”了个寂寞。
        //不能用new ForkliftWebSocketHandler
        registry.addHandler(forkliftWebSocketHandler, "/ws/forklift")
                .setAllowedOrigins("*");
    }
}
