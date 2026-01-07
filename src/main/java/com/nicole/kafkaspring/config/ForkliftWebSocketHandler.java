package com.nicole.kafkaspring.config;


/**
 * @COPYRIGHT (C) 2025 Schenker AG
 * <p>
 * All rights reserved
 */

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Created by JXINQIAN on 12/28/2025.
 */
@Slf4j
@Component
public class ForkliftWebSocketHandler extends TextWebSocketHandler {
    // 虽然还是在内存，但我们通过 Redis 保证每台机器都能触发它
    private final List<WebSocketSession> sessions = new CopyOnWriteArrayList<>();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        sessions.add(session);
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        sessions.remove(session);
    }

    // 修改后的方法
    public void sendMessageToWeb(Object message) {
        try {
            String json;
            if (message instanceof String) {
                // 如果已经是字符串（比如带 @class 的那串），直接赋值，不要再 writeValueAsString 了
                json = (String) message;
            } else {
                // 如果是对象，才序列化
                json = objectMapper.writeValueAsString(message);
            }

            log.info("准备推送到前端的数据: {}", json); // 这里你可以打印看一眼，应该只有一层引号了

            for (WebSocketSession session : sessions) {
                if (session.isOpen()) {
                    session.sendMessage(new TextMessage(json));
                }
            }
        } catch (Exception e) {
            log.error("推送失败", e);
        }
    }
}
