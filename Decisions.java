import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.clients.Metadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.internals.Sender;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.clients.producer.internals.ProducerBatch;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.*;
import org.apache.kafka.common.internals.ClusterResourceListeners;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.record.*;
import org.apache.kafka.common.requests.*;
import org.apache.kafka.common.utils.LogContext;

class Decisions {
    public static void main(String[] args) throws Exception {
        var dir = Path.of(args[0]);
        var tp = new TopicPartition("move", 0);
        var caches = new HashMap<String,Metadata>();
        int index = 0;
        var output = new ArrayList<String>();
        for (String row : Files.readAllLines(dir.resolve("frames"))) {
            String[] fields = row.split(" ");
            String lane = fields[0].equals("fixed") ? "repair" : fields[0];
            var cache = caches.computeIfAbsent(lane, key ->
                new Metadata(100,1000,300000,new LogContext(),new ClusterResourceListeners()));
            var api = ApiKeys.forId(Integer.parseInt(fields[2]));
            short ver = Short.parseShort(fields[3]);
            var bytes = ByteBuffer.wrap(Files.readAllBytes(dir.resolve(index++ + ".bin")));
            ResponseHeader.parse(bytes, api.responseHeaderVersion(ver));
            String decision;
            if (api == ApiKeys.METADATA) {
                var response = MetadataResponse.parse(bytes, ver);
                cache.update(0, response, false, index);
                decision = "metadata";
            } else {
                var response = ProduceResponse.parse(bytes,ver);
                var part = response.data().responses().find("move").partitionResponses().get(0);
                var error = Errors.forCode(part.errorCode());
                decision = error.name();
                if (error.exception() instanceof RetriableException) decision += ":retry";
                if (error.exception() instanceof InvalidMetadataException) decision += ":refresh";
            }
            var node = cache.currentLeader(tp).leader;
            output.add(row + " " + node.map(n -> n.id()).orElse(-1) + " " +
                       node.map(n -> n.port()).orElse(-1) + " " + decision);
        }
        Files.write(dir.resolve("decoded"),output);
        // Exercise the package-private predicate on the classpath of the pinned client.
        var builder = MemoryRecords.builder(ByteBuffer.allocate(1024), Compression.NONE,
                                             TimestampType.CREATE_TIME, 0L);
        var batch = new ProducerBatch(tp, builder, 0L);
        var expired = ProducerBatch.class.getDeclaredMethod("hasReachedDeliveryTimeout",
                                                            long.class,long.class);
        expired.setAccessible(true);
        var samples = new ArrayList<String>();
        // Construct a separate Sender with the experiment's producer settings.
        // No send or metadata request is needed to evaluate this method.
        var props = new Properties();
        props.put("bootstrap.servers", "127.0.0.1:21001");
        props.put("enable.idempotence", "true");
        props.put("acks", "all");
        props.put("request.timeout.ms", "3000");
        props.put("delivery.timeout.ms", "12000");
        props.put("retry.backoff.ms","150");
        props.put("retry.backoff.max.ms","350");
        try (var producer = new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
            var field = KafkaProducer.class.getDeclaredField("sender");
            field.setAccessible(true);
            var sender = (Sender) field.get(producer);
            var retry = Sender.class.getDeclaredMethod("canRetry", ProducerBatch.class,
                ProduceResponse.PartitionResponse.class, long.class);
            retry.setAccessible(true);
            var rejection = new ProduceResponse.PartitionResponse(Errors.NOT_LEADER_OR_FOLLOWER);
            for (long age: new long[]{0, 11999, 12000})
                samples.add(age + " " + expired.invoke(batch,12000L,age) + " " +
                            retry.invoke(sender,batch,rejection,age));
        }
        Files.write(dir.resolve("expiry"),samples);
    }
}
