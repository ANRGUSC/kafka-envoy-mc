import java.util.List;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.metadata.*;
import org.apache.kafka.controller.PartitionChangeBuilder;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.server.common.MetadataVersion;

// Use the real controller's partition change logic on our fixture's assignment.
class Election {
    public static void main(String[] args) {
        var id = Uuid.randomUuid();
        var replicas = List.of(1,2,3);
        var state = new PartitionRegistration(new PartitionRecord().setTopicId(id)
            .setDirectories(List.of(Uuid.randomUuid(), Uuid.randomUuid(), Uuid.randomUuid()))
            .setPartitionId(0).setReplicas(replicas).setIsr(replicas).setLeader(1));
        var change = new PartitionChangeBuilder(state, id, 0, broker -> broker != 1,
            MetadataVersion.latestProduction(), 2, false).setDefaultDirProvider(broker -> Uuid.ZERO_UUID).setTargetIsr(List.of(2,3)).build().orElseThrow();
        var record = (PartitionChangeRecord) change.message();
        System.out.println(record.leader());
    }
}
