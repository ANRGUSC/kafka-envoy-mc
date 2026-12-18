import java.nio.file.*;
import java.nio.ByteBuffer;
import java.util.*;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.requests.*;

// Decode the actual request and response bytes using Kafka 4.4.0.
class Wire {
    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[0]);
        int index = 0;
        List<String> result = new ArrayList<>();
        String cluster = null;
        for (String row: Files.readAllLines(dir.resolve("frames"))) {
            var f = row.split(" ");
            var key = ApiKeys.forId(Integer.parseInt(f[2]));
            short v = Short.parseShort(f[3]);
            var bytes = ByteBuffer.wrap(Files.readAllBytes(dir.resolve(index+".bin")));
            var header = ResponseHeader.parse(bytes, key.responseHeaderVersion(v));
            var body = new ByteBufferAccessor(bytes);
            String label;
            int requested = -1;
            if (key == ApiKeys.API_VERSIONS) {
                var req = ByteBuffer.wrap(Files.readAllBytes(dir.resolve(index+".req")));
                var h = RequestHeader.parse(req);
                var request = ApiVersionsRequest.parse(new ByteBufferAccessor(req), v);
                if (h.correlationId()!=header.correlationId() || h.apiVersion()!=v ||
                    h.apiKey()!=key || !request.isValid()) throw new AssertionError(row);
                requested = request.data().nodeId();
                String cid = request.data().clusterId();
                var error = Errors.forCode(ApiVersionsResponse.parse(body,v).data().errorCode());
                if (requested >= 0 && (cluster == null || !cluster.equals(cid)))
                    throw new AssertionError("unexpected cluster");
                label = error.name();
            } else if (key == ApiKeys.METADATA) {
                var m = MetadataResponse.parse(body,v);
                if (cluster == null) cluster = m.clusterId();
                if (!Objects.equals(cluster,m.clusterId())) throw new AssertionError("cluster changed");
                label = "metadata";
                for (var t: m.data().topics())
                    if ("move".equals(t.name()) && !t.partitions().isEmpty())
                        requested = t.partitions().get(0).leaderId();
            } else {
                var topics = ProduceResponse.parse(body,v).data().responses();
                if (topics.size()!=1) throw new AssertionError(row);
                label = Errors.forCode(topics.iterator().next().partitionResponses().get(0).errorCode()).name();
            }
            result.add(row+" "+requested+" "+label);
            index++;
        }
        Files.write(dir.resolve("wire"), result);
    }
}
