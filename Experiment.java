import java.nio.ByteBuffer;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.requests.*;
import org.apache.kafka.common.serialization.*;

class Experiment {
    public static void main(String[] args) throws Exception {
        String mode = args[0], topic = "retry-" + mode;
        Path dir = Path.of(args[1]);
        var tp = new TopicPartition(topic, 0);
        var props = new Properties();
        props.put("bootstrap.servers", "127.0.0.1:19092");
        props.put("default.api.timeout.ms", "40000");
        org.apache.kafka.common.Uuid topicId;
        try (var admin = Admin.create(props)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short)1)))
                 .all().get(25, TimeUnit.SECONDS);
            topicId = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).topicId();
        }
        var config = new Properties();
        config.putAll(props);
        config.put("enable.idempotence", mode);
        config.put("acks", "all");
        config.put("max.in.flight.requests.per.connection", "1");
        config.put("retries", "5");
        config.put("delivery.timeout.ms", "45000");
        try (var producer = new KafkaProducer<String,String>(
                config, new StringSerializer(), new StringSerializer())) {
            var ack = producer.send(new ProducerRecord<>(topic, 0, "key", "one"))
                              .get(50, TimeUnit.SECONDS);
            System.out.println("Final acknowledged offset " + ack.offset());
        }
        // Verify the withheld frame with Kafka's own protocol implementation.
        var bytes = ByteBuffer.wrap(Files.readAllBytes(dir.resolve("reply.bin")));
        short version = bytes.getShort();
        ResponseHeader.parse(bytes, ApiKeys.PRODUCE.responseHeaderVersion(version));
        var response = new ProduceResponse(new org.apache.kafka.common.message.ProduceResponseData(new ByteBufferAccessor(bytes), version));
        var topics = response.data().responses();
        if (topics.size() != 1) throw new AssertionError("Unexpected topic count");
        var result = topics.iterator().next();
        if (!topic.equals(result.name()) && !topicId.equals(result.getClass().getMethod("topicId").invoke(result)))
            throw new AssertionError("Unexpected topic");
        var partition = result.partitionResponses().get(0);
        if (partition.errorCode() != 0 || partition.baseOffset() != 0 || partition.index() != 0)
            throw new AssertionError("First append was not successful");
        props.put("enable.auto.commit", "false");
        try (var reader = new KafkaConsumer<String,String>(
                props, new StringDeserializer(), new StringDeserializer())) {
            reader.assign(List.of(tp));
            reader.seek(tp, 0L);
            long end = reader.endOffsets(List.of(tp)).get(tp);
            int seen = 0;
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (seen < end && System.nanoTime() < until) {
                for (var r : reader.poll(Duration.ofMillis(500))) {
                    if (!"one".equals(r.value()) || r.offset() != seen++)
                        throw new AssertionError("Unexpected log contents");
                }
            }
            if (seen != end) throw new AssertionError("Incomplete read");
            Files.writeString(dir.resolve("count"), Integer.toString(seen));
            System.out.println("idempotence=" + mode + " records=" + seen);
        }
    }
}
