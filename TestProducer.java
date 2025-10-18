import com.example.kafka.config.KafkaConfig;
import com.example.kafka.producer.MessageProducer;
import com.example.kafka.model.UserEvent;
import com.example.kafka.model.OrderEvent;

import java.time.LocalDateTime;

/**
 * 简单的Kafka生产者测试类
 */
public class TestProducer {
    public static void main(String[] args) {
        System.out.println("=== Kafka生产者测试 ===");
        
        try {
            // 初始化配置和生产者
            KafkaConfig config = new KafkaConfig();
            MessageProducer producer = new MessageProducer(config);
            
            System.out.println("✅ Kafka生产者初始化成功");
            
            // 测试1: 发送用户事件
            UserEvent userEvent = new UserEvent(
                "user-123",
                "testuser",
                "LOGIN",
                LocalDateTime.now()
            );
            producer.sendUserEvent(userEvent);
            System.out.println("✅ 用户事件消息发送成功: " + userEvent.getEventType());
            
            // 测试2: 发送订单事件
            OrderEvent orderEvent = new OrderEvent(
                "order-456",
                "user-123",
                99.99,
                "CREATED",
                LocalDateTime.now()
            );
            producer.sendOrderEvent(orderEvent);
            System.out.println("✅ 订单事件消息发送成功: " + orderEvent.getOrderId());
            
            // 测试3: 发送简单文本消息
            producer.sendMessage("demo-topic", "test-key", "Hello Kafka from Java!");
            System.out.println("✅ 文本消息发送成功");
            
            // 等待消息发送完成
            Thread.sleep(2000);
            
            // 关闭生产者
            producer.close();
            System.out.println("✅ 测试完成，生产者已关闭");
            
        } catch (Exception e) {
            System.err.println("❌ 测试失败: " + e.getMessage());
            e.printStackTrace();
        }
    }
}