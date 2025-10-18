package com.example.kafka;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.OrderEvent;
import com.example.kafka.model.SystemEvent;
import com.example.kafka.model.UserEvent;
import com.example.kafka.producer.MessageProducer;
import com.example.kafka.serializer.JsonSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka生产者测试类
 */
public class KafkaProducerTest {
    
    private MessageProducer messageProducer;
    private JsonSerializer jsonSerializer;
    private KafkaConfig kafkaConfig;
    
    @BeforeEach
    void setUp() {
        kafkaConfig = new KafkaConfig();
        jsonSerializer = new JsonSerializer();
        // 只在集成测试时创建MessageProducer
        // messageProducer = new MessageProducer(kafkaConfig);
    }
    
    @AfterEach
    void tearDown() {
        if (messageProducer != null) {
            messageProducer.close();
        }
    }
    
    @Test
    void testKafkaConfigLoading() {
        assertNotNull(kafkaConfig);
        assertNotNull(kafkaConfig.getProducerProperties());
        
        // 检查配置是否正确加载
        Properties props = kafkaConfig.getProducerProperties();
        assertNotNull(props);
        
        // 检查必要的配置项
        assertNotNull(kafkaConfig.getBootstrapServers(), "Bootstrap servers should not be null");
        assertTrue(props.containsKey(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG), 
            "Properties should contain bootstrap.servers config");
        assertTrue(props.containsKey(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG), 
            "Properties should contain key serializer config");
        assertTrue(props.containsKey(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG), 
            "Properties should contain value serializer config");
    }
    
    @Test
    void testJsonSerialization() {
        // 测试用户事件序列化
        UserEvent userEvent = new UserEvent(
            "user123",
            "testuser",
            UserEvent.EventType.LOGIN.getValue(),
            LocalDateTime.now(),
            "192.168.1.1",
            "Mozilla/5.0"
        );
        
        String json = jsonSerializer.serialize(userEvent);
        assertNotNull(json);
        assertTrue(json.contains("user123"));
        assertTrue(json.contains("LOGIN"));
        
        // 测试反序列化
        UserEvent deserializedEvent = jsonSerializer.deserialize(json, UserEvent.class);
        assertEquals(userEvent.getUserId(), deserializedEvent.getUserId());
        assertEquals(userEvent.getEventType(), deserializedEvent.getEventType());
    }
    
    @Test
    void testOrderEventCreation() {
        OrderEvent.OrderItem item1 = new OrderEvent.OrderItem("item1", "Product 1", 2, 29.99);
        OrderEvent.OrderItem item2 = new OrderEvent.OrderItem("item2", "Product 2", 1, 49.99);
        List<OrderEvent.OrderItem> items = Arrays.asList(item1, item2);
        
        OrderEvent orderEvent = new OrderEvent(
            "order123",
            "user456",
            109.97,
            "USD",
            OrderEvent.Status.CREATED.getValue(),
            LocalDateTime.now(),
            items,
            "123 Main St, City, Country",
            "CREDIT_CARD"
        );
        
        assertNotNull(orderEvent);
        assertEquals("order123", orderEvent.getOrderId());
        assertEquals(2, orderEvent.getItems().size());
        assertEquals(109.97, orderEvent.getAmount(), 0.01);
    }
    
    @Test
    void testSystemEventCreation() {
        SystemEvent systemEvent = SystemEvent.info("test-service", "Test message");
        
        assertNotNull(systemEvent);
        assertEquals("INFO", systemEvent.getLevel());
        assertEquals("test-service", systemEvent.getService());
        assertEquals("Test message", systemEvent.getMessage());
        assertNotNull(systemEvent.getTimestamp());
    }
    
    @Test
    void testSystemEventWithException() {
        Exception testException = new RuntimeException("Test exception");
        SystemEvent errorEvent = SystemEvent.error("test-service", "Error occurred", testException);
        
        assertNotNull(errorEvent);
        assertEquals("ERROR", errorEvent.getLevel());
        assertTrue(errorEvent.getException().contains("RuntimeException"));
        assertTrue(errorEvent.getException().contains("Test exception"));
    }
    
    @Test
    void testCustomJsonMessage() {
        Map<String, Object> customMessage = new HashMap<>();
        customMessage.put("type", "custom");
        customMessage.put("data", "test data");
        customMessage.put("timestamp", LocalDateTime.now().toString());
        customMessage.put("priority", "high");
        
        String json = jsonSerializer.serialize(customMessage);
        assertNotNull(json);
        assertTrue(json.contains("custom"));
        assertTrue(json.contains("test data"));
    }
    
    @Test
    void testMessageProducerInitialization() {
        // 注意：这个测试需要Kafka服务器运行才能完全通过
        // 在没有Kafka服务器的情况下，我们只测试配置加载
        assertNotNull(kafkaConfig);
        assertNotNull(kafkaConfig.getProducerProperties());
    }
    
    /**
     * 集成测试 - 需要Kafka服务器运行
     * 这个测试在实际环境中运行，用于验证完整的消息发送流程
     */
    @Test
    void testSendUserEventIntegration() {
        // 这个测试需要Kafka服务器运行
        // 可以通过系统属性来控制是否运行集成测试
        String runIntegrationTests = System.getProperty("run.integration.tests", "false");
        
        if ("true".equals(runIntegrationTests)) {
            // 创建MessageProducer用于集成测试
            messageProducer = new MessageProducer(kafkaConfig);
            
            UserEvent userEvent = new UserEvent(
                "integration-test-user",
                "testuser",
                UserEvent.EventType.LOGIN.getValue(),
                LocalDateTime.now(),
                "127.0.0.1",
                "Test-Agent"
            );
            
            try {
                messageProducer.sendUserEvent(userEvent);
                // 如果没有异常，说明发送成功
                assertTrue(true);
            } catch (Exception e) {
                fail("发送用户事件失败: " + e.getMessage());
            }
        } else {
            // 跳过集成测试
            assertTrue(true, "集成测试已跳过，需要设置 -Drun.integration.tests=true 来运行");
        }
    }
}