package com.nicole.kafkaspring.config;


/**
 * @COPYRIGHT (C) 2025 Schenker AG
 * <p>
 * All rights reserved
 */

import com.nicole.kafkaspring.entity.ForkliftEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JsonSerde;

/**
 * Created by JXINQIAN on 12/29/2025.
 */
@Configuration
@EnableKafkaStreams
@Slf4j
public class ForkliftStreamProcessor {

    //当一条消息进入 Kafka 时，Kafka 会把它同时分发给 KafkaListener 和 Kafka Streams。
    //自带本地状态存储（RocksDB），支持窗口计算（Windowing），一行代码算均值。
    //定义入口 (Source)：streamsBuilder.stream("forklift-events", ...)。这句话的意思是：“在我的处理逻辑地图上，起点是这个叫 forklift-events 的水库。”
    //构建拓扑 (Topology)：你后面的 .filter(...) 和 .mapValues(...) 是在管道中间安装滤网和转换器。
    //定义出口 (Sink)：最后的 .to("forklift-alerts") 是定义管道的终点。
    //自动启动：因为你类上加了 @EnableKafkaStreams，Spring Boot 启动后，会自动扫描到 StreamsBuilder 类型的 Bean，并把这个“地图”交给 Kafka Streams 引擎去运行。
    @Bean
    public KStream<String, ForkliftEvent> kStream(StreamsBuilder streamsBuilder) {
        // 1. 定义 Serdes (序列化/反序列化)
        JsonSerde<ForkliftEvent> eventSerde = new JsonSerde<>(ForkliftEvent.class);

        // 2. 从 Kafka 读取流
        //forklift-events中有个JUST_PLAIN_TEXT_NOT_JSON，当 eventSerde 尝试解析 JUST_PLAIN_TEXT_NOT_JSON 时：
        //1.Jackson 发现这玩意儿连个 { 都没有，直接摔杯子（抛出 JsonParseException）。
        //2.Spring/Kafka Streams 捕获到这个异常。
        //3.默认策略：由于你没有配置异常处理器，它默认采取 Fail 策略。它认为“输入数据损坏可能导致后续所有的计算逻辑错误”，为了保护数据一致性，它选择直接自杀（Shutdown）。
        //4.但是，Kafka Streams 不会自动使用全局consumer里ErrorHandlingDeserializer配置。 它需要自己专属的异常处理器。
        KStream<String, ForkliftEvent> sourceStream = streamsBuilder.stream(
                "forklift-events",
                Consumed.with(Serdes.String(), eventSerde)
        );

        // 3. 流处理逻辑：检测“超速” (这里简化为坐标跳变过大)
        sourceStream
                .filter((key, value) -> value.getX() > 95) // 模拟一个规则：X坐标超过90就报警
                .mapValues(value -> "【报警】叉车 " + value.getForkliftId() + " 进入危险区域！")
                .to("forklift-alerts", Produced.with(Serdes.String(), Serdes.String()));

        return sourceStream;
    }
}
