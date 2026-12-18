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
    static boolean kip;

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
        if (kip) {
            p.put("metadata.cluster.check.enable", Boolean.toString(port != 33001));
            p.put("metadata.recovery.strategy", "rebootstrap");
            p.put("bootstrap.servers", "127.0.0.1:" + (port == 34001 ? port : port + 2));
            p.put("max.block.ms", "18000");
        }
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
        kip = Files.readString(dir.resolve("versions")).startsWith("4.4.");
        var base = config(31002);
        try (var admin = Admin.create(base);
             var good = producer(21001);
             var stale = producer(22001);
             var repair = producer(23001);
             var unchecked = kip ? producer(33001) : null;
             var isolated = kip ? producer(34001) : null) {
            admin.createTopics(List.of(new NewTopic(topic, Map.of(0, List.of(1,2,3)))
                .configs(Map.of("min.insync.replicas", "2")))).all().get();
            waitLeader(admin, true);
            var clients = kip ? List.of(good, stale, repair, unchecked, isolated) : List.of(good, stale, repair);
            var names = List.of("good", "stale", "repair", "unchecked", "isolated");
            for (int i=0; i<clients.size(); i++)
                clients.get(i).send(new ProducerRecord<>(topic, 0, "k", "warm-"+names.get(i))).get();
            Files.createFile(dir.resolve("kill"));
            while (!Files.exists(dir.resolve("killed"))) Thread.sleep(50);
            waitLeader(admin, false);
            if (kip) while (!Files.exists(dir.resolve("mapped"))) Thread.sleep(25);
            var sends = new ArrayList<Future<RecordMetadata>>();
            for (int i=0; i<clients.size(); i++) {
                var future = clients.get(i).send(new ProducerRecord<>(topic, 0, "k", names.get(i)));
                sends.add(future);
                if (kip && names.get(i).equals("repair")) {
                    if (future.isDone()) throw new AssertionError("Expected pending send");
                    Files.createFile(dir.resolve(names.get(i)+".pending"));
                }
            }
            for (int i=0; i<clients.size(); i++) {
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
                var expected = new ArrayList<>(List.of("good","repair","warm-good","warm-repair","warm-stale"));
                if (kip) {
                    expected.add("warm-isolated");
                    expected.add("warm-unchecked");
                    if (Files.readString(dir.resolve("isolated.result")).equals("ack")) expected.add("isolated");
                    Collections.sort(expected);
                }
                if (end != expected.size() || !values.equals(expected))
                    throw new AssertionError(values);
            }
        }
    }
}
