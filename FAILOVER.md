# Can a producer get stuck after a leader crash?

This page covers Kafka 3.8.1 and 3.9.1. See [KIP-1242](KIP1242.md) for the separate 4.4.0 experiment.

**We observed a retry loop ending in a timeout.** With the correct Envoy configuration the write succeeded after failover in all four version pairs. A deliberately incorrect route kept forwarding requests to a follower even as Kafka repeatedly returned current metadata. Restarting just that route's Envoy instance with the right mapping let a pending write complete without a second application send.

This distinguishes three phenomena. A client may have old metadata, a proxy may forward fresh metadata's endpoint incorrectly, and a model may allow retries forever. Here we reproduced the second with live traffic. The third occurs in the model when we remove the deadline. We found no evidence of an infinite livelock in the tested producer.

## Reproduce

After [setup](README.md#try-it), run from the repository root on a Linux x86-64 test machine with a JDK. Allow several GB of free memory. No external Kafka service is required.

```bash
./failover.sh 3.9.1 1.33.2
# To recheck an existing capture without running the cluster again
./replay.sh evidence/failover.XXXXXXXX  # substitute the directory printed by the run
```

The script starts three combined KRaft nodes with separate internal and proxied listeners. It kills only the first JVM it started as a broker. Run one instance at a time. Use the versions file and matching Kafka libraries cached by the original run for replay. GitHub Actions runs both experiments for all pairs and uploads the evidence per job.

## Measurements

One local crash per row. Each row runs three long-lived idempotent Java producers against the same partition. Numbers count post-election Produce responses with NOT_LEADER_OR_FOLLOWER, including the first rejection. Backoff jitter and scheduling affect the totals.

| Kafka | Envoy | Correct | Swapped | Swapped then repaired |
|---|---|---|---|---|
| 3.8.1 | 1.33.2 | 0, ack | 34, timeout | 3, ack |
| 3.8.1 | 1.34.1 | 0, ack | 34, timeout | 3, ack |
| 3.9.1 | 1.33.2 | 0, ack | 35, timeout | 3, ack |
| 3.9.1 | 1.34.1 | 0, ack | 34, timeout | 3, ack |

1. [Failover.java](Failover.java) creates partition 0 on brokers 1, 2, 3 with minimum ISR 2. It verifies all three replicas are in sync and warms each producer with a successful write to leader 1. The deliberately swapped mappings for 2 and 3 are dormant during these writes.
2. [failover.py](failover.py) sends SIGKILL to broker 1. An independent Admin client on the internal listener verifies the new leader and two in-sync replicas. We wait for election before sending, so these measurements isolate routing after failover. They do not measure election latency or an in-flight crash.
3. Each producer sends one distinct record with acks=all. Metadata points to broker 2. On the swapped path a request for 2 reaches broker 3, which rejects the write. The client retries. The repair instance restarts with the correct mapping after three Produce replies. The persistent fault stays in place until delivery expires at 12 seconds.
4. A consumer checks all five records, including the three warm writes, one normal write and one repaired write. The timed-out record was absent at readback. A producer timeout alone does not establish that a write was absent.

### A transient rejection on the correct path

An additional [CI capture](https://github.com/ANRGUSC/kafka-envoy-mc/actions/runs/50391327358/job/155469782648) for Kafka 3.8.1 and Envoy 1.33.2 showed two NOT_LEADER_OR_FOLLOWER responses from broker 2 itself after metadata advertised it as leader. The third attempt succeeded on that same path. This falsified the initial model's assumption of a fixed reply per destination. The revised checker replays this capture and includes its three-response sequence as a regression check. It represents this interval with a separate readiness transition. The packets alone do not establish the underlying reason for the transient rejections.

## How the checker uses actual code

| Implementation | Input to the state graph |
|---|---|
| Kafka controller [PartitionChangeBuilder](Election.java) | Select the successor for assignment [1,2,3] and remaining ISR [2,3]. Compare against Admin's elected leader. |
| Envoy C++ TCP proxy | Probe each running listener with a tagged ApiVersions frame. The upstream tap records where Envoy sent it. Compare the measured map with actual Produce traffic. |
| Kafka Java client [Metadata and protocol parsers](Decisions.java) | Parse captured response bytes, replay metadata into a fresh cache per producer, extract the leader endpoint, decode Produce errors and classify retry/refresh behavior. |
| Kafka ProducerBatch and Sender | Invoke hasReachedDeliveryTimeout and canRetry for a synthetic batch and follower rejection at 0, 11999 and 12000 ms using the pinned client's private methods. Replay fails if these interfaces change. |

[check_failover.py](check_failover.py) combines these observations with [Stateright-Frontends](https://github.com/ANRGUSC/stateright-frontends) and [Stateright-TL](https://github.com/ANRGUSC/stateright-tl). A no-deadline model checks eventual success assuming the elected leader eventually becomes ready to accept writes (weak fairness). Only the swapped policy admits the repeating cycle **refresh → forward to 3 → reject**. In a second model clock transitions interleave with protocol steps. Under weak fairness for clock advancement, all three policies eventually acknowledge or time out. A very late repair can miss the deadline. The live repair completed in time in every sample.

The six graphs have 29/69, 25/61 and 32/79 states respectively (without/with deadline). The checker replays witnesses and cycles, then projects each live Produce response onto the corresponding timed graph. It coalesces metadata traffic, abstracts reconnections, saturates the rejection counter at three and inserts unobserved clock steps to account for timeout. The time bins represent ordering, not latency predictions.

This is trace-based model checking. The observed endpoints supply transition data and the model checks the decoded responses against leader and readiness state, so the traces are a consistency check, not independent predictions. The experiment runs real binaries but does not explore their entire internal state. Metadata replay uses a fresh Kafka cache, not a snapshot of the live producer. Retry sampling omits changing attempt counts and transaction history. We assume one clean election and no further failures. The swapped mapping is an injected configuration fault, not an Envoy or Kafka defect.

## Evidence

Each run keeps the generated Envoy configurations, broker and client logs, probe results in routes.json, raw numbered responses and their index in frames, parsed rows in decoded, deadline decisions in expiry, summary.json and checker output in check.txt. Each decoded row lists route stage, actual upstream broker, Kafka API key, protocol version, post-kill flag, replayed leader ID, advertised port and response classification. Counts in summary.json labeled metadata include only post-kill Metadata replies whose replayed cache identified the new leader.
