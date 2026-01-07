package com.nicole.kafkaspring.service;


/**
 * @COPYRIGHT (C) 2025 Schenker AG
 * <p>
 * All rights reserved
 */

import com.nicole.kafkaspring.entity.ForkliftEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Created by JXINQIAN on 12/25/2025.
 */
@Service
@Slf4j
public class DigitalTwinService {

    private static final String TOPIC = "forklift-events";
    private final Map<String, ForkliftEvent> forkliftShadows = new ConcurrentHashMap<>();
    private static final String REDIS_KEY_PREFIX = "forklift:shadow:";

    @Autowired
    private KafkaTemplate<String, ForkliftEvent> kafkaTemplate;
    @Autowired
    private RedisTemplate<String, Object> redisTemplate;

    @Bean
    public NewTopic forkliftTopic() {
        return new NewTopic(TOPIC, 3, (short) 1); // 3个分区，1个副本
    }

    @Bean
    public NewTopic dltTopic() {
        return TopicBuilder.name("forklift-events-dlt")
                .partitions(1)
                .replicas(1)
                .build();
    }
    // 发送数据
    public void sendEvent(ForkliftEvent event) {
        log.info("发送事件: {}", event);
        // 这里指定 forkliftId 为 Key，确保同一台车进入同一分区
        kafkaTemplate.send(TOPIC, event.getForkliftId(), event);
    }

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> template) {
        // 设置重试策略：每隔 1 秒重试一次，最多重试 2 次
        log.warn("errorHandler...");
        FixedBackOff backOff = new FixedBackOff(1000L, 2);

        // 创建死信恢复器
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template);
        //DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template,
        //        (record, exception) -> new TopicPartition("forklift-events-dlt", record.partition()));
        return new DefaultErrorHandler(recoverer, backOff);
    }

    // 核心：监听并处理数据
    @KafkaListener(topics = TOPIC, groupId = "${spring.kafka.consumer.group-id}")
    public void handleForkliftEvent(ForkliftEvent event,
                                    @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                    @Header(KafkaHeaders.OFFSET) long offset) {
        if (event.getX() < 0) {
            log.error("检测到非法坐标，触发重试逻辑: {}", event.getX());
            throw new RuntimeException("坐标不能为负数！");
        }
        //forkliftShadows.put(event.getForkliftId(), event);
        String key = REDIS_KEY_PREFIX + event.getForkliftId();
        redisTemplate.opsForValue().set(key, event);
        // 2. 推送到前端 (新加的)←有问题
        //ForkliftWebSocketHandler.broadcast(event);
        // 2. 发送到 Redis 频道，所有实例都会收到这个“通知”
        redisTemplate.convertAndSend("forklift-channel", event);
        log.info("模型接收: 叉车 {} 坐标更新为 ({}, {})，分区 {}, 偏移量 {}",
                event.getForkliftId(), event.getX(), event.getY(), partition, offset);
    }

    // 3. 监听死信队列：专门处理那些失败的消息，通常用于记录日志或报警
    //正常流程：Kafka 消息 -> JsonDeserializer (成功) -> 拿到 ForkliftEvent 对象 -> 调用 consume(event) 方法。
    //异常流程（你的现状）：Kafka 消息 -> JsonDeserializer (失败) -> ErrorHandlingDeserializer 拦截
    // -> 跳过 consume 方法直接把异常扔给 ErrorHandler。
    @KafkaListener(topics = "forklift-events-dlt", groupId = "dlq-manager")
    //如果用ForkliftEvent会无法处理{ "name": "forklift-A1-0001"}这样的脏数据，会再创建一个forklift-events-dlt-dlt
    //public void handleDLQ(ForkliftEvent event) {
    public void handleDLQ(String rawData) {
        log.warn(">>> [死信队列] 收到无法处理的消息，请人工介入: {}", rawData);
    }

    //下面的修改没有生效，原因是Spring 的 ErrorHandlingDeserializer（你在 YML 里配的那个外壳）具有极高的优先级。
    //properties = {
    //    "value.deserializer=org.apache.kafka.common.serialization.StringDeserializer",
    //            "key.deserializer=org.apache.kafka.common.serialization.StringDeserializer"
    //}
    @KafkaListener(topics = "forklift-alerts",
            groupId = "alert-group",
            containerFactory = "stringKafkaListenerContainerFactory")
    public void handleAlerts(String alertMessage) {
        // 通过 WebSocket 把报警发给前端
        // 前端收到这种格式的消息，可以直接弹窗
        log.warn("收到流计算产生的报警: {}", alertMessage);
        redisTemplate.convertAndSend("forklift-channel", Map.of("type", "ALERT", "content", alertMessage));
    }

    private void updateShadowModel(ForkliftEvent event) {
        // 模拟更新内存中的叉车影子模型
    }

    // 提供一个查询接口，看看内存里有什么
    public Map<String, ForkliftEvent> getAllShadows() {
        return forkliftShadows;
    }

    // 查询接口：现在我们要从 Redis 拿了
    public ForkliftEvent getShadow(String forkliftId) {
        return (ForkliftEvent) redisTemplate.opsForValue().get(REDIS_KEY_PREFIX + forkliftId);
    }

    // 获取 Redis 中所有的叉车状态快照
    public Map<String, Object> getAllShadowsFromRedis() {
        // 1. 找到所有以特定前缀开头的 Key
        Set<String> keys = redisTemplate.keys(REDIS_KEY_PREFIX + "*");
        if (keys.isEmpty()) {
            return new HashMap<>();
        }

        // 2. 批量获取数据
        List<Object> values = redisTemplate.opsForValue().multiGet(keys);
        if (values == null || values.isEmpty()) {
            return new HashMap<>();
        }

        // 3. 组装成 Map 返回
        Map<String, Object> allShadows = new HashMap<>();
        int i = 0;
        for (String key : keys) {
            // 去掉前缀，只留 ID 传给前端
            String forkliftId = key.replace(REDIS_KEY_PREFIX, "");
            allShadows.put(forkliftId, values.get(i++));
        }
        return allShadows;
    }
}