import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

class Failover {
    static final String topic = "move";
    static final TopicPartition tp = new TopicPartition(topic, 0);
    static Path dir;

    static Properties config(int port) {
        Properties p = new Properties();
        p.put("bootstrap.servers", "127.0.0.1:" + port);
        p.put("request.timeout.ms", "3000");
        p.put("default.api.timeout.ms", "30000");
        return p;
    }

    static void waitLeader(Admin admin, boolean before) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < until) {
            try {
                var partition = admin.describeTopics(List.of(topic)).allTopicNames()
                    .get(35, TimeUnit.SECONDS).get(topic).partitions().get(0);
                var leader = partition.leader();
                if (leader != null && (before ? leader.id() == 1 : leader.id() > 1)
                    && partition.isr().size() == (before ? 3 : 2)) {
                    System.out.println("Verified " + partition);
                    Files.writeString(dir.resolve(before ? "before" : "after"), "" + leader.id());
                    return;
                }
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof org.apache.kafka.common.errors.RetriableException)) throw e;
            }
            Thread.sleep(150);
        }
        throw new AssertionError("Leader/ISR did not converge");
    }

    static KafkaProducer<String,String> producer(int port) {
        var p = config(port);
        p.put("acks", "all");
        p.put("enable.idempotence", "true");
        p.put("delivery.timeout.ms", "12000");
        p.put("retry.backoff.ms", "150");
        p.put("retry.backoff.max.ms", "350");
        p.put("metadata.max.age.ms", "300000");
        return new KafkaProducer<>(p, new StringSerializer(), new StringSerializer());
    }

    public static void main(String[] args) throws Exception {
        dir = Path.of(args[0]);
        var base = config(31002);
        try (var admin = Admin.create(base);
             var good = producer(21001);
             var stale = producer(22001);
             var repair = producer(23001)) {
            admin.createTopics(List.of(new NewTopic(topic, Map.of(0, List.of(1,2,3)))
                .configs(Map.of("min.insync.replicas", "2")))).all().get();
            waitLeader(admin, true);
            var clients = List.of(good, stale, repair);
            var names = List.of("good", "stale", "repair");
            for (int i=0; i<3; i++)
                clients.get(i).send(new ProducerRecord<>(topic, 0, "k", "warm-"+names.get(i))).get();
            Files.createFile(dir.resolve("kill"));
            while (!Files.exists(dir.resolve("killed"))) Thread.sleep(50);
            waitLeader(admin, false);
            var sends = new ArrayList<Future<RecordMetadata>>();
            for (int i=0; i<3; i++)
                sends.add(clients.get(i).send(new ProducerRecord<>(topic, 0, "k", names.get(i))));
            for (int i=0; i<3; i++) {
                String result;
                try {
                    var ack = sends.get(i).get(25, TimeUnit.SECONDS);
                    result = "ack";
                    System.out.println(names.get(i) + " ack offset " + ack.offset());
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof org.apache.kafka.common.errors.TimeoutException)) throw e;
                    System.out.println(names.get(i) + " " + e.getCause());
                    result = "timeout";
                }
                Files.writeString(dir.resolve(names.get(i)+".result"), result);
            }
            base.put("enable.auto.commit","false");
            try (var reader = new KafkaConsumer<String,String>(base, new StringDeserializer(),
                                                              new StringDeserializer())) {
                reader.assign(List.of(tp));
                reader.seek(tp,0L);
                long end = reader.endOffsets(List.of(tp)).get(tp);
                var values = new ArrayList<String>();
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (values.size()<end && System.nanoTime()<until)
                    for (var r : reader.poll(Duration.ofMillis(300))) values.add(r.value());
                System.out.println("Read back " + values);
                Collections.sort(values);
                if (end != 5 || !values.equals(List.of("good","repair","warm-good","warm-repair","warm-stale")))
                    throw new AssertionError(values);
            }
        }
    }
}
