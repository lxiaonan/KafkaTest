package com.example.kafka.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Kafka配置管理类
 * 负责加载和管理Kafka生产者配置
 */
public class KafkaConfig {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConfig.class);
    
    private final Properties properties;
    
    // 默认配置
    private static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String DEFAULT_KEY_SERIALIZER = StringSerializer.class.getName();
    private static final String DEFAULT_VALUE_SERIALIZER = StringSerializer.class.getName();
    private static final String DEFAULT_ACKS = "all";
    private static final int DEFAULT_RETRIES = 3;
    private static final int DEFAULT_BATCH_SIZE = 16384;
    private static final int DEFAULT_LINGER_MS = 1;
    private static final long DEFAULT_BUFFER_MEMORY = 33554432L;
    
    public KafkaConfig() {
        this.properties = new Properties();
        loadConfiguration();
    }
    
    /**
     * 加载配置文件，如果文件不存在则使用默认配置
     */
    private void loadConfiguration() {
        try {
            // 尝试从classpath加载配置文件
            InputStream inputStream = getClass().getClassLoader()
                .getResourceAsStream("kafka-producer.properties");
            
            if (inputStream != null) {
                properties.load(inputStream);
                logger.info("成功加载Kafka配置文件: kafka-producer.properties");
                inputStream.close();
            } else {
                logger.warn("未找到配置文件 kafka-producer.properties，使用默认配置");
                setDefaultConfiguration();
            }
        } catch (IOException e) {
            logger.error("加载配置文件失败，使用默认配置", e);
            setDefaultConfiguration();
        }
        
        // 验证和补充必要的配置
        validateAndSetDefaults();
        
        logger.info("Kafka配置加载完成:");
        logger.info("  Bootstrap Servers: {}", properties.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG));
        logger.info("  Acks: {}", properties.getProperty(ProducerConfig.ACKS_CONFIG));
        logger.info("  Retries: {}", properties.getProperty(ProducerConfig.RETRIES_CONFIG));
    }
    
    /**
     * 设置默认配置
     */
    private void setDefaultConfiguration() {
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, DEFAULT_BOOTSTRAP_SERVERS);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, DEFAULT_KEY_SERIALIZER);
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, DEFAULT_VALUE_SERIALIZER);
        properties.setProperty(ProducerConfig.ACKS_CONFIG, DEFAULT_ACKS);
        properties.setProperty(ProducerConfig.RETRIES_CONFIG, String.valueOf(DEFAULT_RETRIES));
        properties.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, String.valueOf(DEFAULT_BATCH_SIZE));
        properties.setProperty(ProducerConfig.LINGER_MS_CONFIG, String.valueOf(DEFAULT_LINGER_MS));
        properties.setProperty(ProducerConfig.BUFFER_MEMORY_CONFIG, String.valueOf(DEFAULT_BUFFER_MEMORY));
        
        // 性能优化配置
        properties.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        properties.setProperty(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        properties.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        
        // 超时配置
        properties.setProperty(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "30000");
        properties.setProperty(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000");
    }
    
    /**
     * 验证配置并设置缺失的默认值
     */
    private void validateAndSetDefaults() {
        // 确保必要的配置存在
        if (!properties.containsKey(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)) {
            properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, DEFAULT_BOOTSTRAP_SERVERS);
        }
        
        if (!properties.containsKey(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG)) {
            properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, DEFAULT_KEY_SERIALIZER);
        }
        
        if (!properties.containsKey(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG)) {
            properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, DEFAULT_VALUE_SERIALIZER);
        }
        
        if (!properties.containsKey(ProducerConfig.ACKS_CONFIG)) {
            properties.setProperty(ProducerConfig.ACKS_CONFIG, DEFAULT_ACKS);
        }
        
        // 设置客户端ID
        if (!properties.containsKey(ProducerConfig.CLIENT_ID_CONFIG)) {
            properties.setProperty(ProducerConfig.CLIENT_ID_CONFIG, 
                "kafka-producer-" + System.currentTimeMillis());
        }
    }
    
    /**
     * 获取生产者配置属性
     */
    public Properties getProducerProperties() {
        Properties copy = new Properties();
        copy.putAll(properties);
        return copy;
    }
    
    /**
     * 获取Bootstrap服务器地址
     */
    public String getBootstrapServers() {
        return properties.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG);
    }
    
    /**
     * 获取指定配置项的值
     */
    public String getProperty(String key) {
        return properties.getProperty(key);
    }
    
    /**
     * 设置配置项
     */
    public void setProperty(String key, String value) {
        properties.setProperty(key, value);
    }
    
    /**
     * 获取主题配置
     */
    public static class Topics {
        public static final String USER_EVENTS = "user-events";
        public static final String ORDER_EVENTS = "order-events";
        public static final String SYSTEM_EVENTS = "system-events";
        public static final String DEFAULT_TOPIC = "default-topic";
    }
}