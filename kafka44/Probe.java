import java.io.*;
import java.net.*;
import java.nio.*;
import java.nio.file.*;
import java.util.*;
import org.apache.kafka.common.protocol.*;
import org.apache.kafka.common.requests.*;

// Measure the broker's ApiVersions v5 decision at both surviving upstreams.
class Probe {
    static String ask(int broker, String cluster, int expected) throws Exception {
        short v = 5;
        var b = new ApiVersionsRequest.Builder();
        if (cluster != null) b.setClusterId(cluster);
        if (expected >= 0) b.setNodeId(expected);
        var req = b.build(v);
        var packet = req.serializeWithHeader(new RequestHeader(ApiKeys.API_VERSIONS,v,"probe",42));
        byte[] bytes = new byte[packet.remaining()];
        packet.get(bytes);
        try (var s = new Socket("127.0.0.1",29000+broker)) {
            s.setSoTimeout(5000);
            var out = new DataOutputStream(s.getOutputStream());
            out.writeInt(bytes.length);
            out.write(bytes);
            var in = new DataInputStream(s.getInputStream());
            int len = in.readInt();
            if (len<6 || len>1048576) throw new IOException("Unexpected response size");
            var response = ByteBuffer.wrap(in.readNBytes(len));
            if (ResponseHeader.parse(response,(short)0).correlationId()!=42) throw new IOException();
            var api = ApiVersionsResponse.parse(new ByteBufferAccessor(response),v);
            return Errors.forCode(api.data().errorCode()).name();
        }
    }
    public static void main(String[] args) throws Exception {
        var rows = new ArrayList<String>();
        for (int node : new int[]{2,3}) {
            rows.add(node+" bootstrap "+ask(node,null,-1));
            rows.add(node+" match "+ask(node,args[0],node));
            rows.add(node+" other_node "+ask(node,args[0],5-node));
            rows.add(node+" other_cluster "+ask(node,"different",node));
            rows.add(node+" missing_node "+ask(node,args[0],-1));
            rows.add(node+" missing_cluster "+ask(node,null,node));
        }
        Files.write(Path.of(args[1],"probe"),rows);
    }
}
