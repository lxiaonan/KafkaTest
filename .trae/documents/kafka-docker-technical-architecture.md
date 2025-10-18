# Kafka Docker技术架构文档

## 1. 架构设计

```mermaid
graph TD
    A[客户端应用] --> B[Kafka UI - 端口9000]
    A --> C[Kafka Broker - 端口9092]
    C --> D[Zookeeper - 端口2181]
    
    subgraph "Docker容器层"
        B
        C
        D
    end
    
    subgraph "数据持久化层"
        E[Kafka数据卷]
        F[Zookeeper数据卷]
    end
    
    C --> E
    D --> F
```

## 2. 技术描述
- 前端: Kafka UI (Web界面)
- 后端: Apache Kafka + Apache Zookeeper
- 容器化: Docker + Docker Compose
- 数据存储: 本地数据卷持久化

## 3. 服务定义

| 服务 | 用途 |
|------|------|
| /kafka-ui | Kafka Web管理界面，提供集群监控和管理功能 |
| /kafka | Kafka消息队列服务，处理消息发布和订阅 |
| /zookeeper | 集群协调服务，管理Kafka集群元数据 |

## 4. API定义

### 4.1 Kafka核心API

**消息发布**
```
POST /kafka/topics/{topic}/messages
```

请求参数:
| 参数名称 | 参数类型 | 是否必需 | 描述 |
|----------|----------|----------|------|
| topic | string | true | 主题名称 |
| key | string | false | 消息键 |
| value | string | true | 消息内容 |
| partition | integer | false | 指定分区 |

响应:
| 参数名称 | 参数类型 | 描述 |
|----------|----------|------|
| offset | long | 消息偏移量 |
| partition | integer | 分区号 |
| timestamp | long | 时间戳 |

示例:
```json
{
  "key": "user-123",
  "value": "{\"userId\": 123, \"action\": \"login\"}",
  "partition": 0
}
```

**主题管理**
```
POST /kafka/admin/topics
```

请求参数:
| 参数名称 | 参数类型 | 是否必需 | 描述 |
|----------|----------|----------|------|
| name | string | true | 主题名称 |
| partitions | integer | true | 分区数量 |
| replicationFactor | integer | true | 副本因子 |

## 5. 服务架构图

```mermaid
graph TD
    A[Docker Compose] --> B[容器编排层]
    B --> C[Kafka UI容器]
    B --> D[Kafka容器]
    B --> E[Zookeeper容器]
    
    subgraph 服务层
        C
        D
        E
    end
    
    subgraph 存储层
        F[kafka-data卷]
        G[zookeeper-data卷]
    end
    
    D --> F
    E --> G
```

## 6. 数据模型

### 6.1 数据模型定义

```mermaid
erDiagram
    TOPIC ||--o{ PARTITION : contains
    PARTITION ||--o{ MESSAGE : stores
    CONSUMER_GROUP ||--o{ CONSUMER : includes
    CONSUMER ||--o{ PARTITION : consumes

    TOPIC {
        string name PK
        int partitions
        int replicationFactor
        map config
    }
    PARTITION {
        int id PK
        string topic_name FK
        long highWaterMark
        long logSize
    }
    MESSAGE {
        long offset PK
        int partition_id FK
        string key
        string value
        long timestamp
    }
    CONSUMER_GROUP {
        string groupId PK
        string state
        string protocol
    }
    CONSUMER {
        string consumerId PK
        string groupId FK
        string clientId
    }
```

### 6.2 Docker Compose配置

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    volumes:
      - zookeeper-data:/var/lib/zookeeper/data
      - zookeeper-logs:/var/lib/zookeeper/log
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:latest
    container_name: kafka
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: true
    volumes:
      - kafka-data:/var/lib/kafka/data
    ports:
      - "9092:9092"

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
    ports:
      - "9000:8080"

volumes:
  kafka-data:
  zookeeper-data:
  zookeeper-logs:
```

### 6.3 环境变量配置

**Kafka配置**
```bash
# Kafka Broker配置
KAFKA_BROKER_ID=1
KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181
KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
KAFKA_AUTO_CREATE_TOPICS_ENABLE=true

# 性能调优
KAFKA_NUM_NETWORK_THREADS=8
KAFKA_NUM_IO_THREADS=8
KAFKA_SOCKET_SEND_BUFFER_BYTES=102400
KAFKA_SOCKET_RECEIVE_BUFFER_BYTES=102400
```

**Zookeeper配置**
```bash
# Zookeeper基础配置
ZOOKEEPER_CLIENT_PORT=2181
ZOOKEEPER_TICK_TIME=2000
ZOOKEEPER_INIT_LIMIT=5
ZOOKEEPER_SYNC_LIMIT=2
```

**Kafka UI配置**
```bash
# UI界面配置
KAFKA_CLUSTERS_0_NAME=local
KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka:9092
KAFKA_CLUSTERS_0_ZOOKEEPER=zookeeper:2181
DYNAMIC_CONFIG_ENABLED=true
```