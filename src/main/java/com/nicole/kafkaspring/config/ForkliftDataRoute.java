package com.nicole.kafkaspring.config;


/**
 * @COPYRIGHT (C) 2025 Schenker AG
 * <p>
 * All rights reserved
 */

import org.apache.camel.builder.RouteBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Created by JXINQIAN on 12/29/2025.
 */
@Component
public class ForkliftDataRoute extends RouteBuilder {

    // 默认Linux 路径, docker compose中挂载了路径
    @Value("${app.file-source-path:/tmp/forklift}")
    private String fileSourcePath;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    //这个代码是用Apache Camel（一个强大的集成框架）写的路由（Route），专门模拟叉车（Forklift）或AGV小车的位置数据上报。
    //它不是直接“走MQTT协议”，而是把生成的叉车数据发送到Kafka topic
    @Override
    public void configure() throws Exception {

        // 场景 A：定时生成器（模拟传感器每 5 秒发一次数据），模拟AGV小车：走 MQTT 协议。
        from("timer:simulate?period=5000")
                .process(exchange -> {
                    // 随机生成一个 A1 车的坐标
                    double x = Math.random() * 100;
                    double y = Math.random() * 100;
                    exchange.getIn().setBody("{\"forkliftId\":\"forklift-A1-0001\", \"x\":" + x + ", \"y\":" + y + ", \"status\":\"MOVING\", \"timestamp\":" + System.currentTimeMillis() + "}");
                })
                // 路由到 Kafka
                .to("kafka:forklift-events?brokers=" + bootstrapServers);

        // 场景 B：监控本地文件夹，模拟旧货架传感器：定期往某个 FTP 文件夹丢 CSV 文件。
        // 只要在目录下新建文件，Camel 就会读取并发送, 文件处理完毕后会被删除
        from("file:"+ fileSourcePath +"?delete=true")
                .log("检测到新文件: ${header.CamelFileName}")
                .split(body().tokenize("\n")) // 假设文件里每行一辆车
                .process(exchange -> {
                    String line = exchange.getIn().getBody(String.class);
                    String[] parts = line.split(",");
                    // 将简单的 CSV 转为 JSON
                    String json = String.format(
                            "{\"forkliftId\":\"%s\", \"x\":%s, \"y\":%s, \"status\":\"MOVING\", \"timestamp\":%d}",
                            parts[0], parts[1], parts[2], System.currentTimeMillis()
                    );
                    exchange.getIn().setBody(json);
                })
                .to("kafka:forklift-events?brokers=" + bootstrapServers);
    }
}
