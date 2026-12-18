import java.nio.ByteBuffer;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.internal.*;
import org.apache.kafka.storage.internals.log.ProducerStateEntry;

class KafkaDecision {
    public static void main(String[] args) throws Exception {
        var cls = ProducerStateEntry.class;
        var empty = cls.getDeclaredMethod("empty",long.class);
        var add = cls.getDeclaredMethod("addBatch",short.class,int.class,long.class,int.class,long.class);
        var duplicate = cls.getDeclaredMethod("findDuplicateBatch", RecordBatch.class);
        for (var m : new java.lang.reflect.Method[]{empty,add,duplicate}) m.setAccessible(true);
        for (int prior = 0; prior <= 1; prior++) {
            var state = empty.invoke(null,7L);
            if (prior == 1) add.invoke(state,(short)0,0,0L,0,0L);
            var builder = MemoryRecords.builder(ByteBuffer.allocate(1024), Compression.NONE,
                                                0L,7L,(short)0,0,false);
            builder.append(0L, (byte[])null, new byte[]{1});
            var batch = builder.build().batches().iterator().next();
            System.out.println(((java.util.Optional<?>)duplicate.invoke(state,batch)).isPresent());
        }
    }
}
