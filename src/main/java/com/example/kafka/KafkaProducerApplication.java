package com.example.kafka;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.producer.MessageProducer;
import com.example.kafka.model.UserEvent;
import com.example.kafka.model.OrderEvent;
import com.example.kafka.model.SystemEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.Scanner;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Kafka消息生产者主应用程序
 * 支持多种消息类型的发送和交互式操作
 */
public class KafkaProducerApplication {
    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerApplication.class);
    
    private static MessageProducer messageProducer;
    private static ScheduledExecutorService scheduler;
    
    public static void main(String[] args) {
        logger.info("启动Kafka消息生产者应用程序...");
        
        try {
            // 初始化Kafka配置和生产者
            KafkaConfig config = new KafkaConfig();
            messageProducer = new MessageProducer(config);
            scheduler = Executors.newScheduledThreadPool(2);
            
            // 显示菜单
            showMenu();
            
            // 启动交互式命令行界面
            startInteractiveMode();
            
        } catch (Exception e) {
            logger.error("应用程序启动失败", e);
        } finally {
            shutdown();
        }
    }
    
    private static void showMenu() {
        System.out.println("\n=== Kafka消息生产者 ===");
        System.out.println("1. 发送用户事件消息");
        System.out.println("2. 发送订单事件消息");
        System.out.println("3. 发送系统事件消息");
        System.out.println("4. 发送自定义JSON消息");
        System.out.println("5. 批量发送测试消息");
        System.out.println("6. 启动自动消息生成器");
        System.out.println("7. 停止自动消息生成器");
        System.out.println("0. 退出程序");
        System.out.println("========================");
    }
    
    private static void startInteractiveMode() {
        Scanner scanner = new Scanner(System.in);
        boolean running = true;
        
        while (running) {
            System.out.print("\n请选择操作 (输入数字): ");
            String input = scanner.nextLine().trim();
            
            try {
                switch (input) {
                    case "1":
                        sendUserEvent(scanner);
                        break;
                    case "2":
                        sendOrderEvent(scanner);
                        break;
                    case "3":
                        sendSystemEvent(scanner);
                        break;
                    case "4":
                        sendCustomMessage(scanner);
                        break;
                    case "5":
                        sendBatchMessages();
                        break;
                    case "6":
                        startAutoMessageGenerator();
                        break;
                    case "7":
                        stopAutoMessageGenerator();
                        break;
                    case "0":
                        running = false;
                        break;
                    case "help":
                    case "h":
                        showMenu();
                        break;
                    default:
                        System.out.println("无效选项，请重新输入 (输入 'h' 查看帮助)");
                }
            } catch (Exception e) {
                logger.error("操作执行失败", e);
                System.out.println("操作失败: " + e.getMessage());
            }
        }
        
        scanner.close();
    }
    
    private static void sendUserEvent(Scanner scanner) {
        System.out.print("输入用户ID: ");
        String userId = scanner.nextLine().trim();
        
        System.out.print("输入用户名: ");
        String username = scanner.nextLine().trim();
        
        System.out.print("输入事件类型 (LOGIN/LOGOUT/REGISTER): ");
        String eventType = scanner.nextLine().trim().toUpperCase();
        
        UserEvent userEvent = new UserEvent(userId, username, eventType, LocalDateTime.now());
        
        messageProducer.sendUserEvent(userEvent);
        System.out.println("✅ 用户事件消息发送成功!");
    }
    
    private static void sendOrderEvent(Scanner scanner) {
        System.out.print("输入订单ID: ");
        String orderId = scanner.nextLine().trim();
        
        System.out.print("输入用户ID: ");
        String userId = scanner.nextLine().trim();
        
        System.out.print("输入订单金额: ");
        double amount = Double.parseDouble(scanner.nextLine().trim());
        
        System.out.print("输入订单状态 (CREATED/PAID/SHIPPED/DELIVERED): ");
        String status = scanner.nextLine().trim().toUpperCase();
        
        OrderEvent orderEvent = new OrderEvent(orderId, userId, amount, status, LocalDateTime.now());
        
        messageProducer.sendOrderEvent(orderEvent);
        System.out.println("✅ 订单事件消息发送成功!");
    }
    
    private static void sendSystemEvent(Scanner scanner) {
        System.out.print("输入事件类型 (INFO/WARNING/ERROR): ");
        String level = scanner.nextLine().trim().toUpperCase();
        
        System.out.print("输入服务名称: ");
        String service = scanner.nextLine().trim();
        
        System.out.print("输入消息内容: ");
        String message = scanner.nextLine().trim();
        
        SystemEvent systemEvent = new SystemEvent(level, service, message, LocalDateTime.now());
        
        messageProducer.sendSystemEvent(systemEvent);
        System.out.println("✅ 系统事件消息发送成功!");
    }
    
    private static void sendCustomMessage(Scanner scanner) {
        System.out.print("输入主题名称: ");
        String topic = scanner.nextLine().trim();
        
        System.out.print("输入消息键 (可选，直接回车跳过): ");
        String key = scanner.nextLine().trim();
        if (key.isEmpty()) key = null;
        
        System.out.print("输入JSON消息内容: ");
        String message = scanner.nextLine().trim();
        
        messageProducer.sendMessage(topic, key, message);
        System.out.println("✅ 自定义消息发送成功!");
    }
    
    private static void sendBatchMessages() {
        System.out.println("正在发送批量测试消息...");
        
        // 发送多种类型的测试消息
        for (int i = 1; i <= 5; i++) {
            UserEvent userEvent = new UserEvent(
                "user" + i, 
                "testuser" + i, 
                "LOGIN", 
                LocalDateTime.now()
            );
            messageProducer.sendUserEvent(userEvent);
            
            OrderEvent orderEvent = new OrderEvent(
                "order" + i, 
                "user" + i, 
                99.99 * i, 
                "CREATED", 
                LocalDateTime.now()
            );
            messageProducer.sendOrderEvent(orderEvent);
            
            SystemEvent systemEvent = new SystemEvent(
                "INFO", 
                "test-service", 
                "批量测试消息 #" + i, 
                LocalDateTime.now()
            );
            messageProducer.sendSystemEvent(systemEvent);
        }
        
        System.out.println("✅ 批量消息发送完成! (共发送15条消息)");
    }
    
    private static void startAutoMessageGenerator() {
        if (scheduler.isShutdown()) {
            scheduler = Executors.newScheduledThreadPool(2);
        }
        
        // 每5秒发送一条用户事件
        scheduler.scheduleAtFixedRate(() -> {
            try {
                UserEvent event = new UserEvent(
                    "auto-user-" + System.currentTimeMillis(),
                    "autouser",
                    "LOGIN",
                    LocalDateTime.now()
                );
                messageProducer.sendUserEvent(event);
                logger.info("自动发送用户事件: {}", event.getUserId());
            } catch (Exception e) {
                logger.error("自动发送用户事件失败", e);
            }
        }, 0, 5, TimeUnit.SECONDS);
        
        // 每10秒发送一条系统事件
        scheduler.scheduleAtFixedRate(() -> {
            try {
                SystemEvent event = new SystemEvent(
                    "INFO",
                    "auto-service",
                    "自动生成的系统消息 - " + LocalDateTime.now(),
                    LocalDateTime.now()
                );
                messageProducer.sendSystemEvent(event);
                logger.info("自动发送系统事件");
            } catch (Exception e) {
                logger.error("自动发送系统事件失败", e);
            }
        }, 0, 10, TimeUnit.SECONDS);
        
        System.out.println("✅ 自动消息生成器已启动!");
        System.out.println("   - 每5秒发送一条用户事件");
        System.out.println("   - 每10秒发送一条系统事件");
    }
    
    private static void stopAutoMessageGenerator() {
        if (!scheduler.isShutdown()) {
            scheduler.shutdown();
            System.out.println("✅ 自动消息生成器已停止!");
        } else {
            System.out.println("⚠️ 自动消息生成器未运行");
        }
    }
    
    private static void shutdown() {
        logger.info("正在关闭应用程序...");
        
        if (scheduler != null && !scheduler.isShutdown()) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        
        if (messageProducer != null) {
            messageProducer.close();
        }
        
        logger.info("应用程序已关闭");
    }
}