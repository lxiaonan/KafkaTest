package com.example.kafka;

import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kafka生产者集成测试
 * 使用MockProducer模拟Kafka集群，测试消息发送功能
 */
public class KafkaProducerIntegrationTest {

    private MockProducer<String, String> mockProducer;

    @BeforeEach
    void setUp() {
        // 创建MockProducer，自动完成发送
        mockProducer = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
    }

    @Test
    @DisplayName("测试简单文本消息发送")
    void testSendSimpleMessage() {
        // 准备测试数据
        String topic = "test-topic";
        String message = "Hello Kafka!";

        // 创建ProducerRecord
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, message);
        
        // 发送消息到MockProducer
        mockProducer.send(record);

        // 验证消息已发送
        List<ProducerRecord<String, String>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        ProducerRecord<String, String> sentRecord = sentRecords.get(0);
        assertEquals(topic, sentRecord.topic());
        assertEquals(message, sentRecord.value());
        assertNull(sentRecord.key()); // 没有设置key
        
        System.out.println("✅ 简单文本消息发送测试通过");
        System.out.println("发送的消息: " + sentRecord.value());
    }

    @Test
    @DisplayName("测试带键值的消息发送")
    void testSendMessageWithKey() {
        // 准备测试数据
        String topic = "test-topic";
        String key = "user-123";
        String message = "User login event";

        // 创建ProducerRecord
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, message);
        
        // 发送消息到MockProducer
        mockProducer.send(record);

        // 验证消息已发送
        List<ProducerRecord<String, String>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        ProducerRecord<String, String> sentRecord = sentRecords.get(0);
        assertEquals(topic, sentRecord.topic());
        assertEquals(key, sentRecord.key());
        assertEquals(message, sentRecord.value());
        
        System.out.println("✅ 带键值的消息发送测试通过");
        System.out.println("消息键: " + sentRecord.key());
        System.out.println("消息值: " + sentRecord.value());
    }

    @Test
    @DisplayName("测试JSON格式消息发送")
    void testSendJsonMessage() {
        // 准备测试数据
        String topic = "user-events";
        String key = "user-456";
        String jsonMessage = "{\"userId\":456,\"action\":\"purchase\",\"amount\":99.99,\"timestamp\":\"2024-01-15T10:30:00Z\"}";

        // 创建ProducerRecord
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, jsonMessage);
        
        // 发送消息到MockProducer
        mockProducer.send(record);

        // 验证消息已发送
        List<ProducerRecord<String, String>> sentRecords = mockProducer.history();
        assertEquals(1, sentRecords.size());
        
        ProducerRecord<String, String> sentRecord = sentRecords.get(0);
        assertEquals(topic, sentRecord.topic());
        assertEquals(key, sentRecord.key());
        assertEquals(jsonMessage, sentRecord.value());
        
        // 验证JSON格式
        assertTrue(sentRecord.value().contains("\"userId\":456"));
        assertTrue(sentRecord.value().contains("\"action\":\"purchase\""));
        
        System.out.println("✅ JSON格式消息发送测试通过");
        System.out.println("JSON消息: " + sentRecord.value());
    }

    @Test
    @DisplayName("测试批量消息发送")
    void testSendMultipleMessages() {
        String topic = "batch-topic";
        
        // 发送多条消息
        for (int i = 1; i <= 5; i++) {
            String key = "batch-" + i;
            String message = "Batch message " + i;
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, message);
            mockProducer.send(record);
        }

        // 验证所有消息已发送
        List<ProducerRecord<String, String>> sentRecords = mockProducer.history();
        assertEquals(5, sentRecords.size());
        
        // 验证每条消息
        for (int i = 0; i < 5; i++) {
            ProducerRecord<String, String> record = sentRecords.get(i);
            assertEquals(topic, record.topic());
            assertEquals("batch-" + (i + 1), record.key());
            assertEquals("Batch message " + (i + 1), record.value());
        }
        
        System.out.println("✅ 批量消息发送测试通过");
        System.out.println("发送了 " + sentRecords.size() + " 条消息");
    }

    @Test
    @DisplayName("测试消息发送性能")
    void testMessageSendingPerformance() {
        String topic = "performance-topic";
        int messageCount = 1000;
        
        long startTime = System.currentTimeMillis();
        
        // 发送大量消息
        for (int i = 1; i <= messageCount; i++) {
            String key = "perf-" + i;
            String message = "Performance test message " + i;
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, message);
            mockProducer.send(record);
        }
        
        long endTime = System.currentTimeMillis();
        long duration = endTime - startTime;
        
        // 验证消息数量
        List<ProducerRecord<String, String>> sentRecords = mockProducer.history();
        assertEquals(messageCount, sentRecords.size());
        
        System.out.println("✅ 消息发送性能测试通过");
        System.out.println("发送 " + messageCount + " 条消息耗时: " + duration + " ms");
        System.out.println("平均每条消息耗时: " + (duration / (double) messageCount) + " ms");
    }
}