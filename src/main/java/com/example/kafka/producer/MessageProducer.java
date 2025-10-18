package com.example.kafka.producer;

import com.example.kafka.config.KafkaConfig;
import com.example.kafka.model.UserEvent;
import com.example.kafka.model.OrderEvent;
import com.example.kafka.model.SystemEvent;
import com.example.kafka.serializer.JsonSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Future;

/**
 * Kafka消息生产者
 * 负责发送各种类型的消息到Kafka集群
 */
public class MessageProducer {
    private static final Logger logger = LoggerFactory.getLogger(MessageProducer.class);
    
    private final KafkaProducer<String, String> producer;
    private final JsonSerializer jsonSerializer;
    
    public MessageProducer(KafkaConfig config) {
        this.producer = new KafkaProducer<>(config.getProducerProperties());
        this.jsonSerializer = new JsonSerializer();
        
        logger.info("Kafka消息生产者初始化完成");
        logger.info("连接到Kafka集群: {}", config.getBootstrapServers());
    }
    
    /**
     * 发送用户事件消息
     */
    public void sendUserEvent(UserEvent userEvent) {
        try {
            String json = jsonSerializer.serialize(userEvent);
            ProducerRecord<String, String> record = new ProducerRecord<>(
                KafkaConfig.Topics.USER_EVENTS,
                userEvent.getUserId(),
                json
            );
            
            sendMessage(record, "用户事件");
            
        } catch (Exception e) {
            logger.error("发送用户事件失败: {}", userEvent, e);
            throw new RuntimeException("发送用户事件失败", e);
        }
    }
    
    /**
     * 发送订单事件消息
     */
    public void sendOrderEvent(OrderEvent orderEvent) {
        try {
            String json = jsonSerializer.serialize(orderEvent);
            ProducerRecord<String, String> record = new ProducerRecord<>(
                KafkaConfig.Topics.ORDER_EVENTS,
                orderEvent.getOrderId(),
                json
            );
            
            sendMessage(record, "订单事件");
            
        } catch (Exception e) {
            logger.error("发送订单事件失败: {}", orderEvent, e);
            throw new RuntimeException("发送订单事件失败", e);
        }
    }
    
    /**
     * 发送系统事件消息
     */
    public void sendSystemEvent(SystemEvent systemEvent) {
        try {
            String json = jsonSerializer.serialize(systemEvent);
            ProducerRecord<String, String> record = new ProducerRecord<>(
                KafkaConfig.Topics.SYSTEM_EVENTS,
                systemEvent.getService(),
                json
            );
            
            sendMessage(record, "系统事件");
            
        } catch (Exception e) {
            logger.error("发送系统事件失败: {}", systemEvent, e);
            throw new RuntimeException("发送系统事件失败", e);
        }
    }
    
    /**
     * 发送自定义消息到指定主题
     */
    public void sendMessage(String topic, String key, String message) {
        try {
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, message);
            sendMessage(record, "自定义消息");
            
        } catch (Exception e) {
            logger.error("发送自定义消息失败 - Topic: {}, Key: {}, Message: {}", topic, key, message, e);
            throw new RuntimeException("发送自定义消息失败", e);
        }
    }
    
    /**
     * 异步发送消息
     */
    public Future<RecordMetadata> sendMessageAsync(String topic, String key, String message) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, message);
        
        return producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                logger.error("异步发送消息失败 - Topic: {}, Key: {}", topic, key, exception);
            } else {
                logger.debug("异步消息发送成功 - Topic: {}, Partition: {}, Offset: {}", 
                    metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }
    
    /**
     * 批量发送消息
     */
    public void sendBatchMessages(String topic, String[] keys, String[] messages) {
        if (keys.length != messages.length) {
            throw new IllegalArgumentException("键和消息数组长度必须相同");
        }
        
        try {
            for (int i = 0; i < keys.length; i++) {
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, keys[i], messages[i]);
                producer.send(record);
            }
            
            // 强制发送所有批量消息
            producer.flush();
            logger.info("批量发送 {} 条消息到主题: {}", keys.length, topic);
            
        } catch (Exception e) {
            logger.error("批量发送消息失败", e);
            throw new RuntimeException("批量发送消息失败", e);
        }
    }
    
    /**
     * 发送消息的通用方法
     */
    private void sendMessage(ProducerRecord<String, String> record, String messageType) {
        try {
            Future<RecordMetadata> future = producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    logger.error("{}发送失败 - Topic: {}, Key: {}", messageType, record.topic(), record.key(), exception);
                } else {
                    logger.info("{}发送成功 - Topic: {}, Partition: {}, Offset: {}, Key: {}", 
                        messageType, metadata.topic(), metadata.partition(), metadata.offset(), record.key());
                }
            });
            
            // 可选：等待发送完成（同步发送）
            // RecordMetadata metadata = future.get(5, TimeUnit.SECONDS);
            
        } catch (Exception e) {
            logger.error("发送{}时发生异常", messageType, e);
            throw new RuntimeException("发送消息失败", e);
        }
    }
    
    /**
     * 强制发送所有缓冲的消息
     */
    public void flush() {
        producer.flush();
        logger.debug("强制发送所有缓冲消息");
    }
    
    /**
     * 获取生产者指标信息
     */
    public void printMetrics() {
        producer.metrics().forEach((metricName, metric) -> {
            if (metricName.group().equals("producer-metrics")) {
                logger.info("Metric: {} = {}", metricName.name(), metric.metricValue());
            }
        });
    }
    
    /**
     * 关闭生产者
     */
    public void close() {
        try {
            logger.info("正在关闭Kafka生产者...");
            producer.close();
            logger.info("Kafka生产者已关闭");
        } catch (Exception e) {
            logger.error("关闭Kafka生产者时发生错误", e);
        }
    }
}