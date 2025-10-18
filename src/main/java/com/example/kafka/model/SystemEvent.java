package com.example.kafka.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.Objects;

/**
 * 系统事件模型
 * 表示系统级别的事件，如日志、监控、告警等
 */
public class SystemEvent {
    
    @JsonProperty("level")
    private String level;
    
    @JsonProperty("service")
    private String service;
    
    @JsonProperty("message")
    private String message;
    
    @JsonProperty("timestamp")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime timestamp;
    
    @JsonProperty("host")
    private String host;
    
    @JsonProperty("thread")
    private String thread;
    
    @JsonProperty("logger")
    private String logger;
    
    @JsonProperty("exception")
    private String exception;
    
    @JsonProperty("metadata")
    private Map<String, Object> metadata;
    
    // 默认构造函数（Jackson需要）
    public SystemEvent() {}
    
    // 主要构造函数
    public SystemEvent(String level, String service, String message, LocalDateTime timestamp) {
        this.level = level;
        this.service = service;
        this.message = message;
        this.timestamp = timestamp;
        this.host = getLocalHostname();
        this.thread = Thread.currentThread().getName();
    }
    
    // 完整构造函数
    public SystemEvent(String level, String service, String message, LocalDateTime timestamp,
                      String host, String thread, String logger, String exception, Map<String, Object> metadata) {
        this.level = level;
        this.service = service;
        this.message = message;
        this.timestamp = timestamp;
        this.host = host;
        this.thread = thread;
        this.logger = logger;
        this.exception = exception;
        this.metadata = metadata;
    }
    
    // Getter和Setter方法
    public String getLevel() {
        return level;
    }
    
    public void setLevel(String level) {
        this.level = level;
    }
    
    public String getService() {
        return service;
    }
    
    public void setService(String service) {
        this.service = service;
    }
    
    public String getMessage() {
        return message;
    }
    
    public void setMessage(String message) {
        this.message = message;
    }
    
    public LocalDateTime getTimestamp() {
        return timestamp;
    }
    
    public void setTimestamp(LocalDateTime timestamp) {
        this.timestamp = timestamp;
    }
    
    public String getHost() {
        return host;
    }
    
    public void setHost(String host) {
        this.host = host;
    }
    
    public String getThread() {
        return thread;
    }
    
    public void setThread(String thread) {
        this.thread = thread;
    }
    
    public String getLogger() {
        return logger;
    }
    
    public void setLogger(String logger) {
        this.logger = logger;
    }
    
    public String getException() {
        return exception;
    }
    
    public void setException(String exception) {
        this.exception = exception;
    }
    
    public Map<String, Object> getMetadata() {
        return metadata;
    }
    
    public void setMetadata(Map<String, Object> metadata) {
        this.metadata = metadata;
    }
    
    /**
     * 获取本地主机名
     */
    private String getLocalHostname() {
        try {
            return java.net.InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown-host";
        }
    }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SystemEvent that = (SystemEvent) o;
        return Objects.equals(level, that.level) &&
               Objects.equals(service, that.service) &&
               Objects.equals(message, that.message) &&
               Objects.equals(timestamp, that.timestamp) &&
               Objects.equals(host, that.host);
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(level, service, message, timestamp, host);
    }
    
    @Override
    public String toString() {
        return "SystemEvent{" +
               "level='" + level + '\'' +
               ", service='" + service + '\'' +
               ", message='" + message + '\'' +
               ", timestamp=" + timestamp +
               ", host='" + host + '\'' +
               ", thread='" + thread + '\'' +
               ", logger='" + logger + '\'' +
               ", exception='" + exception + '\'' +
               ", metadata=" + metadata +
               '}';
    }
    
    /**
     * 日志级别枚举
     */
    public enum Level {
        TRACE("TRACE"),
        DEBUG("DEBUG"),
        INFO("INFO"),
        WARN("WARN"),
        ERROR("ERROR"),
        FATAL("FATAL");
        
        private final String value;
        
        Level(String value) {
            this.value = value;
        }
        
        public String getValue() {
            return value;
        }
        
        @Override
        public String toString() {
            return value;
        }
    }
    
    /**
     * 创建INFO级别的系统事件
     */
    public static SystemEvent info(String service, String message) {
        return new SystemEvent(Level.INFO.getValue(), service, message, LocalDateTime.now());
    }
    
    /**
     * 创建WARN级别的系统事件
     */
    public static SystemEvent warn(String service, String message) {
        return new SystemEvent(Level.WARN.getValue(), service, message, LocalDateTime.now());
    }
    
    /**
     * 创建ERROR级别的系统事件
     */
    public static SystemEvent error(String service, String message) {
        return new SystemEvent(Level.ERROR.getValue(), service, message, LocalDateTime.now());
    }
    
    /**
     * 创建带异常信息的ERROR级别系统事件
     */
    public static SystemEvent error(String service, String message, Exception exception) {
        SystemEvent event = new SystemEvent(Level.ERROR.getValue(), service, message, LocalDateTime.now());
        event.setException(exception.getClass().getSimpleName() + ": " + exception.getMessage());
        return event;
    }
}