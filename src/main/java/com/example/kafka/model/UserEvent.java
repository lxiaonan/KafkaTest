package com.example.kafka.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.LocalDateTime;
import java.util.Objects;

/**
 * 用户事件模型
 * 表示用户相关的业务事件，如登录、注册、登出等
 */
public class UserEvent {
    
    @JsonProperty("user_id")
    private String userId;
    
    @JsonProperty("username")
    private String username;
    
    @JsonProperty("event_type")
    private String eventType;
    
    @JsonProperty("timestamp")
    @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss")
    private LocalDateTime timestamp;
    
    @JsonProperty("ip_address")
    private String ipAddress;
    
    @JsonProperty("user_agent")
    private String userAgent;
    
    // 默认构造函数（Jackson需要）
    public UserEvent() {}
    
    // 主要构造函数
    public UserEvent(String userId, String username, String eventType, LocalDateTime timestamp) {
        this.userId = userId;
        this.username = username;
        this.eventType = eventType;
        this.timestamp = timestamp;
    }
    
    // 完整构造函数
    public UserEvent(String userId, String username, String eventType, LocalDateTime timestamp, 
                    String ipAddress, String userAgent) {
        this.userId = userId;
        this.username = username;
        this.eventType = eventType;
        this.timestamp = timestamp;
        this.ipAddress = ipAddress;
        this.userAgent = userAgent;
    }
    
    // Getter和Setter方法
    public String getUserId() {
        return userId;
    }
    
    public void setUserId(String userId) {
        this.userId = userId;
    }
    
    public String getUsername() {
        return username;
    }
    
    public void setUsername(String username) {
        this.username = username;
    }
    
    public String getEventType() {
        return eventType;
    }
    
    public void setEventType(String eventType) {
        this.eventType = eventType;
    }
    
    public LocalDateTime getTimestamp() {
        return timestamp;
    }
    
    public void setTimestamp(LocalDateTime timestamp) {
        this.timestamp = timestamp;
    }
    
    public String getIpAddress() {
        return ipAddress;
    }
    
    public void setIpAddress(String ipAddress) {
        this.ipAddress = ipAddress;
    }
    
    public String getUserAgent() {
        return userAgent;
    }
    
    public void setUserAgent(String userAgent) {
        this.userAgent = userAgent;
    }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        UserEvent userEvent = (UserEvent) o;
        return Objects.equals(userId, userEvent.userId) &&
               Objects.equals(username, userEvent.username) &&
               Objects.equals(eventType, userEvent.eventType) &&
               Objects.equals(timestamp, userEvent.timestamp);
    }
    
    @Override
    public int hashCode() {
        return Objects.hash(userId, username, eventType, timestamp);
    }
    
    @Override
    public String toString() {
        return "UserEvent{" +
               "userId='" + userId + '\'' +
               ", username='" + username + '\'' +
               ", eventType='" + eventType + '\'' +
               ", timestamp=" + timestamp +
               ", ipAddress='" + ipAddress + '\'' +
               ", userAgent='" + userAgent + '\'' +
               '}';
    }
    
    /**
     * 用户事件类型枚举
     */
    public enum EventType {
        LOGIN("LOGIN"),
        LOGOUT("LOGOUT"),
        REGISTER("REGISTER"),
        PASSWORD_CHANGE("PASSWORD_CHANGE"),
        PROFILE_UPDATE("PROFILE_UPDATE"),
        EMAIL_VERIFICATION("EMAIL_VERIFICATION");
        
        private final String value;
        
        EventType(String value) {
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
}