package com.example.kafka.serializer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JSON序列化工具类
 * 负责将Java对象序列化为JSON字符串
 */
public class JsonSerializer {
    private static final Logger logger = LoggerFactory.getLogger(JsonSerializer.class);
    
    private final ObjectMapper objectMapper;
    
    public JsonSerializer() {
        this.objectMapper = new ObjectMapper();
        configureObjectMapper();
    }
    
    /**
     * 配置ObjectMapper
     */
    private void configureObjectMapper() {
        // 注册Java 8时间模块
        objectMapper.registerModule(new JavaTimeModule());
        
        // 禁用将日期写为时间戳
        objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        
        // 美化JSON输出（可选）
        objectMapper.enable(SerializationFeature.INDENT_OUTPUT);
        
        // 忽略空值
        objectMapper.configure(SerializationFeature.WRITE_NULL_MAP_VALUES, false);
    }
    
    /**
     * 将对象序列化为JSON字符串
     */
    public String serialize(Object object) {
        try {
            String json = objectMapper.writeValueAsString(object);
            logger.debug("对象序列化成功: {} -> {}", object.getClass().getSimpleName(), json);
            return json;
        } catch (JsonProcessingException e) {
            logger.error("对象序列化失败: {}", object, e);
            throw new RuntimeException("JSON序列化失败", e);
        }
    }
    
    /**
     * 将JSON字符串反序列化为指定类型的对象
     */
    public <T> T deserialize(String json, Class<T> clazz) {
        try {
            T object = objectMapper.readValue(json, clazz);
            logger.debug("JSON反序列化成功: {} -> {}", json, clazz.getSimpleName());
            return object;
        } catch (JsonProcessingException e) {
            logger.error("JSON反序列化失败: {} -> {}", json, clazz.getSimpleName(), e);
            throw new RuntimeException("JSON反序列化失败", e);
        }
    }
    
    /**
     * 获取ObjectMapper实例
     */
    public ObjectMapper getObjectMapper() {
        return objectMapper;
    }
}