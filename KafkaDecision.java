import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.*;
import org.apache.kafka.storage.internals.log.ProducerStateEntry;

// Evaluate Kafka's duplicate predicate for every reachable idempotent
// broker decision in this one-record model. Rebuild fresh state per row.
class KafkaDecision {
    public static void main(String[] args) {
        for (int prior = 0; prior <= 1; prior++) {
            long pid = 7;
            short epoch = 0;
            var state = ProducerStateEntry.empty(pid);
            if (prior == 1) state.addBatch(epoch, 0, 0L, 0, 0L);
            var records = MemoryRecords.withIdempotentRecords(
                Compression.NONE, pid, epoch, 0, new SimpleRecord(new byte[]{1}));
            var batch = records.batches().iterator().next();
            System.out.println(state.findDuplicateBatch(batch).isPresent());
        }
    }
}
