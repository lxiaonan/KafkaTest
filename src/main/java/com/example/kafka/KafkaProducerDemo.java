package com.example.kafka;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.producer.MessageProducer;
import com.example.kafka.model.UserEvent;
import com.example.kafka.model.OrderEvent;

import java.time.LocalDateTime;
import java.util.Scanner;
import java.util.concurrent.ExecutionException;

/**
 * Kafka生产者演示程序
 * 用于演示如何发送不同类型的消息到Kafka
 */
public class KafkaProducerDemo {

    private static final String DEFAULT_TOPIC = "demo-topic";
    private static MessageProducer producer;
    private static Scanner scanner;

    public static void main(String[] args) {
        System.out.println("=== Kafka消息生产者演示程序 ===");
        System.out.println();

        try {
            // 初始化生产者
            initializeProducer();
            
            // 显示菜单
            showMenu();
            
            // 处理用户输入
            handleUserInput();
            
        } catch (Exception e) {
            System.err.println("程序运行出错: " + e.getMessage());
            e.printStackTrace();
        } finally {
            cleanup();
        }
    }

    private static void initializeProducer() {
        System.out.println("正在初始化Kafka生产者...");
        
        try {
            // 加载配置
            KafkaConfig config = new KafkaConfig();
            System.out.println("✅ Kafka配置加载成功");
            System.out.println("Bootstrap Servers: " + config.getBootstrapServers());
            
            // 创建生产者
            producer = new MessageProducer(config);
            System.out.println("✅ Kafka生产者初始化成功");
            System.out.println();
            
        } catch (Exception e) {
            System.err.println("❌ Kafka生产者初始化失败: " + e.getMessage());
            System.err.println("请确保:");
            System.err.println("1. Kafka集群正在运行 (docker-compose up -d)");
            System.err.println("2. 配置文件 kafka-producer.properties 存在且正确");
            throw new RuntimeException("生产者初始化失败", e);
        }
    }

    private static void showMenu() {
        System.out.println("请选择要执行的操作:");
        System.out.println("1. 发送简单文本消息");
        System.out.println("2. 发送带键值的消息");
        System.out.println("3. 发送JSON格式消息");
        System.out.println("4. 发送用户事件消息");
        System.out.println("5. 批量发送消息");
        System.out.println("6. 发送自定义消息");
        System.out.println("7. 显示帮助信息");
        System.out.println("0. 退出程序");
        System.out.println();
    }

    private static void handleUserInput() {
        scanner = new Scanner(System.in);
        
        while (true) {
            System.out.print("请输入选项 (0-7): ");
            String input = scanner.nextLine().trim();
            
            try {
                switch (input) {
                    case "1":
                        sendSimpleMessage();
                        break;
                    case "2":
                        sendKeyValueMessage();
                        break;
                    case "3":
                        sendJsonMessage();
                        break;
                    case "4":
                        sendUserEventMessage();
                        break;
                    case "5":
                        sendBatchMessages();
                        break;
                    case "6":
                        sendCustomMessage();
                        break;
                    case "7":
                        showHelp();
                        break;
                    case "0":
                        System.out.println("正在退出程序...");
                        return;
                    default:
                        System.out.println("❌ 无效选项，请输入 0-7");
                }
            } catch (Exception e) {
                System.err.println("❌ 操作失败: " + e.getMessage());
            }
            
            System.out.println();
        }
    }

    private static void sendSimpleMessage() throws ExecutionException, InterruptedException {
        System.out.println("=== 发送简单文本消息 ===");
        System.out.print("请输入消息内容: ");
        String message = scanner.nextLine();
        
        if (message.trim().isEmpty()) {
            message = "Hello Kafka! 这是一条测试消息。";
        }
        
        producer.sendMessage(DEFAULT_TOPIC, null, message);
        System.out.println("✅ 消息发送成功!");
        System.out.println("Topic: " + DEFAULT_TOPIC);
        System.out.println("Message: " + message);
    }

    private static void sendKeyValueMessage() throws ExecutionException, InterruptedException {
        System.out.println("=== 发送带键值的消息 ===");
        System.out.print("请输入消息键 (Key): ");
        String key = scanner.nextLine();
        System.out.print("请输入消息值 (Value): ");
        String value = scanner.nextLine();
        
        if (key.trim().isEmpty()) {
            key = "user-" + System.currentTimeMillis();
        }
        if (value.trim().isEmpty()) {
            value = "用户操作事件";
        }
        
        producer.sendMessage(DEFAULT_TOPIC, key, value);
        System.out.println("✅ 消息发送成功!");
        System.out.println("Topic: " + DEFAULT_TOPIC);
        System.out.println("Key: " + key);
        System.out.println("Value: " + value);
    }

    private static void sendJsonMessage() throws ExecutionException, InterruptedException {
        System.out.println("=== 发送JSON格式消息 ===");
        
        // 创建示例订单事件
        OrderEvent orderEvent = new OrderEvent(
            "order-" + System.currentTimeMillis(),
            "user-123",
            99.99,
            "CREATED",
            LocalDateTime.now()
        );
        
        producer.sendOrderEvent(orderEvent);
        
        System.out.println("✅ JSON消息发送成功!");
        System.out.println("Topic: order-events");
        System.out.println("Order ID: " + orderEvent.getOrderId());
        System.out.println("User ID: " + orderEvent.getUserId());
        System.out.println("Amount: " + orderEvent.getAmount());
    }

    private static void sendUserEventMessage() throws ExecutionException, InterruptedException {
        System.out.println("=== 发送用户事件消息 ===");
        
        // 创建用户事件
        UserEvent userEvent = new UserEvent(
            "user-456",
            "testuser",
            "LOGIN",
            LocalDateTime.now()
        );
        
        producer.sendUserEvent(userEvent);
        
        System.out.println("✅ 用户事件消息发送成功!");
        System.out.println("Topic: user-events");
        System.out.println("User ID: " + userEvent.getUserId());
        System.out.println("Event Type: " + userEvent.getEventType());
        System.out.println("Username: " + userEvent.getUsername());
    }

    private static void sendBatchMessages() throws ExecutionException, InterruptedException {
        System.out.println("=== 批量发送消息 ===");
        System.out.print("请输入要发送的消息数量 (默认10): ");
        String countStr = scanner.nextLine();
        
        int count = 10;
        try {
            if (!countStr.trim().isEmpty()) {
                count = Integer.parseInt(countStr);
            }
        } catch (NumberFormatException e) {
            System.out.println("输入无效，使用默认值 10");
        }
        
        System.out.println("正在发送 " + count + " 条消息...");
        
        long startTime = System.currentTimeMillis();
        
        for (int i = 1; i <= count; i++) {
            String key = "batch-" + i;
            String message = "批量消息 #" + i + " - " + System.currentTimeMillis();
            producer.sendMessage("batch-topic", key, message);
            
            if (i % 100 == 0) {
                System.out.println("已发送 " + i + " 条消息...");
            }
        }
        
        long endTime = System.currentTimeMillis();
        long duration = endTime - startTime;
        
        System.out.println("✅ 批量消息发送完成!");
        System.out.println("发送数量: " + count + " 条");
        System.out.println("耗时: " + duration + " ms");
        System.out.println("平均速度: " + (count * 1000.0 / duration) + " 条/秒");
    }

    private static void sendCustomMessage() throws ExecutionException, InterruptedException {
        System.out.println("=== 发送自定义消息 ===");
        System.out.print("请输入Topic名称: ");
        String topic = scanner.nextLine();
        System.out.print("请输入消息键 (可选): ");
        String key = scanner.nextLine();
        System.out.print("请输入消息内容: ");
        String message = scanner.nextLine();
        
        if (topic.trim().isEmpty()) {
            topic = DEFAULT_TOPIC;
        }
        
        if (key.trim().isEmpty()) {
            producer.sendMessage(topic, null, message);
            System.out.println("✅ 自定义消息发送成功!");
            System.out.println("Topic: " + topic);
            System.out.println("Message: " + message);
        } else {
            producer.sendMessage(topic, key, message);
            System.out.println("✅ 自定义消息发送成功!");
            System.out.println("Topic: " + topic);
            System.out.println("Key: " + key);
            System.out.println("Message: " + message);
        }
    }

    private static void showHelp() {
        System.out.println("=== 帮助信息 ===");
        System.out.println("本程序演示了如何使用Kafka生产者发送不同类型的消息:");
        System.out.println();
        System.out.println("1. 简单文本消息 - 发送纯文本消息到默认Topic");
        System.out.println("2. 带键值的消息 - 发送带有Key的消息，用于分区路由");
        System.out.println("3. JSON格式消息 - 发送结构化的JSON数据");
        System.out.println("4. 用户事件消息 - 发送用户行为事件数据");
        System.out.println("5. 批量发送消息 - 测试高吞吐量消息发送");
        System.out.println("6. 自定义消息 - 自定义Topic、Key和消息内容");
        System.out.println();
        System.out.println("使用前请确保:");
        System.out.println("- Kafka集群正在运行: docker-compose up -d");
        System.out.println("- 可以通过 http://localhost:9000 访问Kafka UI");
        System.out.println("- 配置文件 kafka-producer.properties 正确配置");
    }

    private static void cleanup() {
        if (producer != null) {
            try {
                producer.close();
                System.out.println("✅ Kafka生产者已关闭");
            } catch (Exception e) {
                System.err.println("关闭生产者时出错: " + e.getMessage());
            }
        }
        
        if (scanner != null) {
            scanner.close();
        }
    }
}