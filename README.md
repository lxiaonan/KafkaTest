# Kafka Producer Demo

一个完整的Kafka消息生产者项目，支持多种消息类型，使用Docker部署Kafka集群和UI界面。

## 项目概述

本项目提供了一个功能完整的Kafka消息生产者示例，包含：

- **Docker Compose配置**：一键部署Kafka集群、Zookeeper和Kafka UI
- **Java Maven项目**：实现多种类型的消息生产者
- **多种消息类型**：用户事件、订单事件、系统事件和自定义JSON消息
- **完整的配置**：生产级别的Kafka配置和日志配置
- **单元测试**：确保代码质量和功能正确性

## 技术栈

- **Kafka**: 3.6.1 (最新稳定版)
- **Java**: 17+
- **Maven**: 3.8+
- **Docker**: 20.10+
- **Docker Compose**: 2.0+

## 项目结构

```
kafka-producer-demo/
├── docker-compose.yml              # Docker Compose配置文件
├── pom.xml                        # Maven项目配置
├── README.md                      # 项目说明文档
├── src/
│   ├── main/
│   │   ├── java/com/example/kafka/
│   │   │   ├── KafkaProducerApplication.java    # 主应用程序
│   │   │   ├── config/
│   │   │   │   └── KafkaConfig.java             # Kafka配置管理
│   │   │   ├── model/
│   │   │   │   ├── UserEvent.java               # 用户事件模型
│   │   │   │   ├── OrderEvent.java              # 订单事件模型
│   │   │   │   └── SystemEvent.java             # 系统事件模型
│   │   │   ├── producer/
│   │   │   │   └── MessageProducer.java         # 消息生产者
│   │   │   └── serializer/
│   │   │       └── JsonSerializer.java          # JSON序列化工具
│   │   └── resources/
│   │       ├── kafka-producer.properties        # Kafka生产者配置
│   │       ├── application.properties           # 应用程序配置
│   │       └── logback.xml                      # 日志配置
│   └── test/
│       └── java/com/example/kafka/
│           └── KafkaProducerTest.java           # 单元测试
└── logs/                                        # 日志文件目录（运行时创建）
```

## 快速开始

### 1. 环境准备

确保您的系统已安装：

- Docker Desktop (Windows/Mac) 或 Docker Engine (Linux)
- Docker Compose
- Java 17 或更高版本
- Maven 3.8 或更高版本

### 2. 启动Kafka集群

在项目根目录下运行：

```bash
# 启动Kafka集群（包含Zookeeper和Kafka UI）
docker-compose up -d

# 查看服务状态
docker-compose ps

# 查看日志
docker-compose logs -f kafka
```

服务启动后，可以通过以下地址访问：

- **Kafka UI**: http://localhost:8080
- **Kafka Broker**: localhost:9092
- **Zookeeper**: localhost:2181

### 3. 编译Java项目

```bash
# 编译项目
mvn clean compile

# 运行测试
mvn test

# 打包项目
mvn clean package
```

### 4. 运行Kafka生产者

```bash
# 方式1：使用Maven运行
mvn exec:java -Dexec.mainClass="com.example.kafka.KafkaProducerApplication"

# 方式2：使用Java直接运行
java -cp target/classes:target/dependency/* com.example.kafka.KafkaProducerApplication

# 方式3：运行打包后的JAR文件
java -jar target/kafka-producer-demo-1.0.0.jar
```

## 功能特性

### 支持的消息类型

1. **用户事件 (UserEvent)**
   - 登录、注销、注册、更新资料等用户行为
   - 包含用户ID、用户名、事件类型、时间戳、IP地址等信息

2. **订单事件 (OrderEvent)**
   - 订单创建、确认、处理、发货、完成等订单状态变化
   - 包含订单ID、用户ID、金额、货币、状态、商品列表等信息

3. **系统事件 (SystemEvent)**
   - 系统日志、监控、告警等系统级事件
   - 包含日志级别、服务名、消息、时间戳、主机信息等

4. **自定义JSON消息**
   - 支持发送任意JSON格式的自定义消息
   - 灵活的消息结构，适应各种业务需求

### 交互式操作菜单

运行应用程序后，您将看到以下操作菜单：

```
=== Kafka Producer Demo ===
1. 发送用户事件
2. 发送订单事件
3. 发送系统事件
4. 发送自定义JSON消息
5. 批量发送消息
6. 启动自动消息生成器
7. 显示生产者指标
8. 退出
请选择操作 (1-8):
```

### 批量发送功能

支持批量发送消息，提高吞吐量：

```java
// 批量发送用户事件
List<UserEvent> userEvents = Arrays.asList(
    new UserEvent("user1", "alice", UserEvent.EventType.LOGIN, LocalDateTime.now()),
    new UserEvent("user2", "bob", UserEvent.EventType.REGISTER, LocalDateTime.now())
);
messageProducer.sendUserEventsBatch(userEvents);
```

### 自动消息生成器

内置自动消息生成器，用于测试和演示：

- 自动生成各种类型的示例消息
- 可配置生成间隔和数量
- 支持启动/停止控制

## 配置说明

### Kafka生产者配置 (kafka-producer.properties)

```properties
# 基本连接配置
bootstrap.servers=localhost:9092
client.id=kafka-producer-demo

# 性能配置
batch.size=16384
linger.ms=5
buffer.memory=33554432

# 可靠性配置
acks=all
retries=3
enable.idempotence=true

# 压缩配置
compression.type=snappy
```

### 应用程序配置 (application.properties)

```properties
# 主题配置
kafka.topics.user-events=user-events
kafka.topics.order-events=order-events
kafka.topics.system-events=system-events
kafka.topics.custom-messages=custom-messages

# 消息生成配置
message.generator.enabled=true
message.generator.interval.seconds=5
message.generator.batch.size=10
```

## 监控和管理

### Kafka UI界面

访问 http://localhost:8080 可以查看：

- **集群信息**：Broker状态、主题列表、分区信息
- **消息监控**：实时消息流、消费者组状态
- **主题管理**：创建、删除、配置主题
- **消费者管理**：查看消费者组、消费进度

### 生产者指标

应用程序内置指标显示功能：

```
=== 生产者指标 ===
发送的消息总数: 1250
发送成功的消息数: 1248
发送失败的消息数: 2
平均批处理大小: 15.6
平均发送延迟: 2.3ms
```

### 日志监控

日志文件位置：`logs/kafka-producer.log`

日志级别配置：
- 应用程序日志：DEBUG
- Kafka客户端日志：WARN
- 根日志级别：INFO

## 测试

### 运行单元测试

```bash
# 运行所有测试
mvn test

# 运行特定测试类
mvn test -Dtest=KafkaProducerTest

# 运行集成测试（需要Kafka服务器运行）
mvn test -Drun.integration.tests=true
```

### 测试覆盖的功能

- Kafka配置加载
- JSON序列化/反序列化
- 消息模型创建和验证
- 消息生产者初始化
- 集成测试（需要Kafka服务器）

## 故障排除

### 常见问题

1. **连接Kafka失败**
   ```
   错误：org.apache.kafka.common.errors.TimeoutException
   解决：确保Kafka服务已启动，检查端口9092是否可访问
   ```

2. **Docker容器启动失败**
   ```bash
   # 检查端口占用
   netstat -an | findstr :9092
   
   # 重新启动服务
   docker-compose down
   docker-compose up -d
   ```

3. **Java编译错误**
   ```bash
   # 检查Java版本
   java -version
   
   # 清理并重新编译
   mvn clean compile
   ```

### 调试模式

启用调试日志：

```bash
# 修改logback.xml中的日志级别
<logger name="com.example.kafka" level="DEBUG"/>

# 或者通过系统属性
java -Dlogging.level.com.example.kafka=DEBUG -jar target/kafka-producer-demo-1.0.0.jar
```

## 性能优化

### 生产者性能调优

1. **批处理优化**
   ```properties
   batch.size=32768
   linger.ms=10
   ```

2. **压缩优化**
   ```properties
   compression.type=lz4
   ```

3. **内存优化**
   ```properties
   buffer.memory=67108864
   ```

### 主题配置优化

```bash
# 创建高性能主题
docker exec kafka kafka-topics.sh --create \
  --topic high-performance-topic \
  --partitions 6 \
  --replication-factor 1 \
  --config compression.type=lz4 \
  --config min.insync.replicas=1 \
  --bootstrap-server localhost:9092
```

## 扩展开发

### 添加新的消息类型

1. 在`model`包中创建新的消息模型类
2. 在`MessageProducer`中添加对应的发送方法
3. 在主应用程序中添加菜单选项
4. 编写相应的单元测试

### 集成其他系统

项目提供了良好的扩展性，可以轻松集成：

- **Spring Boot**：将代码迁移到Spring Boot项目
- **微服务架构**：作为消息发布服务
- **监控系统**：集成Prometheus、Grafana等
- **消息队列**：与其他MQ系统对接

## 许可证

本项目采用MIT许可证，详见LICENSE文件。

## 贡献

欢迎提交Issue和Pull Request来改进项目。

## 联系方式

如有问题或建议，请通过以下方式联系：

- 项目Issues：[GitHub Issues](https://github.com/your-repo/kafka-producer-demo/issues)
- 邮箱：your-email@example.com

---

**注意**：本项目仅用于学习和演示目的，生产环境使用前请根据实际需求进行安全性和性能优化。