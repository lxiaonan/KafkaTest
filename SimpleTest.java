import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

public class SimpleTest {
    public static void main(String[] args) {
        System.out.println("=== 简单Kafka生产者测试 ===");
        
        // Kafka配置
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 0);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.println("✅ Kafka生产者已初始化");
            
            // 发送测试消息
            String topic = "test-topic";
            String message = "Hello Kafka! 这是一条测试消息";
            
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, "test-key", message);
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    System.out.println("✅ 消息发送成功:");
                    System.out.println("  Topic: " + metadata.topic());
                    System.out.println("  Partition: " + metadata.partition());
                    System.out.println("  Offset: " + metadata.offset());
                } else {
                    System.err.println("❌ 消息发送失败: " + exception.getMessage());
                }
            });
            
            // 等待消息发送完成
            producer.flush();
            System.out.println("✅ 测试完成");
            
        } catch (Exception e) {
            System.err.println("❌ 测试失败: " + e.getMessage());
            e.printStackTrace();
        }
    }
}