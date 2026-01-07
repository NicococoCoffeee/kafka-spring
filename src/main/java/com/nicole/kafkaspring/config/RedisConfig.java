package com.nicole.kafkaspring.config;


/**
 * @COPYRIGHT (C) 2025 Schenker AG
 * <p>
 * All rights reserved
 */

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.jsontype.impl.LaissezFaireSubTypeValidator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.redis.listener.adapter.MessageListenerAdapter;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;

/**
 * Created by JXINQIAN on 12/27/2025.
 */
@Configuration
public class RedisConfig {

    @Bean
    public RedisTemplate<String, Object> redisTemplate(RedisConnectionFactory connectionFactory) {
        RedisTemplate<String, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(connectionFactory);
        template.setKeySerializer(new StringRedisSerializer());

        // 1. 创建 ObjectMapper 并配置
        ObjectMapper mapper = new ObjectMapper();
        // 这行是关键：它会在 JSON 里包含类信息
        mapper.activateDefaultTyping(LaissezFaireSubTypeValidator.instance,
                ObjectMapper.DefaultTyping.NON_FINAL,
                JsonTypeInfo.As.PROPERTY);

        // 2. 将配置好的 mapper 传给 Serializer
        GenericJackson2JsonRedisSerializer serializer = new GenericJackson2JsonRedisSerializer(mapper);

        template.setValueSerializer(serializer);
        template.setHashValueSerializer(serializer);
        template.afterPropertiesSet();
        return template;
    }

    //Spring 的设计非常有规律，所有的 Starter 基本都遵循 “容器 + 适配器 + 处理器” 的公式：
    //
    //容器 (Container)：负责连接和管理（比如 RedisMessageListenerContainer）。它就像是一个收发室，负责接线。
    //适配器 (Adapter)：负责把收到的原始数据转成你能理解的形式（比如 MessageListenerAdapter）。
    //处理器 (Handler/Subscriber)：这是你写业务逻辑的地方。
    @Bean
    RedisMessageListenerContainer container(RedisConnectionFactory connectionFactory,
                                            MessageListenerAdapter listenerAdapter) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        // 订阅 forklift-channel 频道
        container.addMessageListener(listenerAdapter, new PatternTopic("forklift-channel"));
        return container;
    }

    @Bean
    MessageListenerAdapter listenerAdapter(RedisReceiver receiver, RedisTemplate<String, Object> redisTemplate) {
        MessageListenerAdapter adapter = new MessageListenerAdapter(receiver, "receiveMessage");

        //// 🔥 核心修复：把你在上面定义的那个带有 Jackson 配置的序列化器塞给适配器
        //// 这样它在收到消息时，会自动根据 @class 把 JSON 变回 ForkliftEvent 对象
        //adapter.setSerializer(redisTemplate.getValueSerializer());

        return adapter;
    }
}