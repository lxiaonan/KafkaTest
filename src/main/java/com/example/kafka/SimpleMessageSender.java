package com.example.kafka;

import com.example.kafka.config.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Scanner;
import java.util.concurrent.Future;

/**
 * 简单的消息发送器
 * 通过命令行输入向test-topic发送消息
 */
public class SimpleMessageSender {
    private static final Logger logger = LoggerFactory.getLogger(SimpleMessageSender.class);
    private static final String TOPIC_NAME = "test-topic";
    
    private final KafkaProducer<String, String> producer;
    private final Scanner scanner;
    
    public SimpleMessageSender() {
        // 使用现有的Kafka配置
        KafkaConfig config = new KafkaConfig();
        this.producer = new KafkaProducer<>(config.getProducerProperties());
        this.scanner = new Scanner(System.in);
        
        logger.info("SimpleMessageSender 初始化完成");
        logger.info("连接到Kafka集群: {}", config.getBootstrapServers());
        logger.info("目标主题: {}", TOPIC_NAME);
    }
    
    /**
     * 启动消息发送器
     */
    public void start() {
        System.out.println("=== Kafka 消息发送器 ===");
        System.out.println("目标主题: " + TOPIC_NAME);
        System.out.println("输入消息内容，按回车发送");
        System.out.println("输入 'quit' 或 'exit' 退出程序");
        System.out.println("========================");
        
        try {
            while (true) {
                System.out.print("请输入消息: ");
                String input = scanner.nextLine().trim();
                
                // 检查退出命令
                if ("quit".equalsIgnoreCase(input) || "exit".equalsIgnoreCase(input)) {
                    System.out.println("正在退出程序...");
                    break;
                }
                
                // 跳过空消息
                if (input.isEmpty()) {
                    System.out.println("消息不能为空，请重新输入");
                    continue;
                }
                
                // 发送消息
                sendMessage(input);
            }
        } catch (Exception e) {
            logger.error("程序运行时发生错误", e);
            System.err.println("程序运行时发生错误: " + e.getMessage());
        } finally {
            close();
        }
    }
    
    /**
     * 发送消息到test-topic
     */
    private void sendMessage(String message) {
        try {
            // 使用当前时间戳作为消息键
            String key = String.valueOf(System.currentTimeMillis());
            
            // 创建生产者记录
            ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC_NAME, key, message);
            
            // 异步发送消息
            Future<RecordMetadata> future = producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    logger.error("消息发送失败 - Key: {}, Message: {}", key, message, exception);
                    System.err.println("❌ 消息发送失败: " + exception.getMessage());
                } else {
                    logger.info("消息发送成功 - Topic: {}, Partition: {}, Offset: {}, Key: {}", 
                        metadata.topic(), metadata.partition(), metadata.offset(), key);
                    System.out.println("✅ 消息发送成功!");
                    System.out.println("   主题: " + metadata.topic());
                    System.out.println("   分区: " + metadata.partition());
                    System.out.println("   偏移量: " + metadata.offset());
                    System.out.println("   消息键: " + key);
                    System.out.println();
                }
            });
            
            // 可选：等待发送完成（同步模式）
            // RecordMetadata metadata = future.get(5, TimeUnit.SECONDS);
            
        } catch (Exception e) {
            logger.error("发送消息时发生异常 - Message: {}", message, e);
            System.err.println("❌ 发送消息时发生异常: " + e.getMessage());
        }
    }
    
    /**
     * 关闭资源
     */
    private void close() {
        try {
            System.out.println("正在关闭连接...");
            
            // 确保所有消息都发送完成
            producer.flush();
            
            // 关闭生产者
            producer.close();
            
            // 关闭扫描器
            scanner.close();
            
            System.out.println("程序已退出");
            logger.info("SimpleMessageSender 已关闭");
            
        } catch (Exception e) {
            logger.error("关闭资源时发生错误", e);
            System.err.println("关闭资源时发生错误: " + e.getMessage());
        }
    }
    
    /**
     * 主方法
     */
    public static void main(String[] args) {
        try {
            SimpleMessageSender sender = new SimpleMessageSender();
            sender.start();
        } catch (Exception e) {
            System.err.println("启动程序时发生错误: " + e.getMessage());
            e.printStackTrace();
        }
    }
}