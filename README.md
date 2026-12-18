# Kafka retries through Envoy

[![Kafka through Envoy](https://github.com/ANRGUSC/kafka-envoy-mc/actions/workflows/check.yml/badge.svg)](https://github.com/ANRGUSC/kafka-envoy-mc/actions/workflows/check.yml)

**What happens if Kafka stores a record but the producer never receives the acknowledgment?**
Send one record, discard the first successful response, and watch the Java producer reconnect through Envoy. Compare the log with a prediction from [Stateright-TL](https://github.com/ANRGUSC/stateright-tl) using [Stateright-Frontends](https://github.com/ANRGUSC/stateright-frontends).

| Producer setting | Expected records after retry | Why |
|---|---:|---|
| Idempotence on | 1 | Kafka recognizes the batch in the same producer session |
| Idempotence off | 2 | Both attempts append |

The second row is an intentional control. Neither outcome indicates an upstream defect.

## Try it

Use Linux x86-64 with Git, Rust 1.90+, Python 3.10+, JDK 17 or 21, Bash, curl, tar and GNU coreutils. The model alone needs no JDK or services.

```bash
git clone https://github.com/ANRGUSC/kafka-envoy-mc.git
cd kafka-envoy-mc
./setup.sh             # build the pinned checker once
./run.sh               # model and trace replay
./live.sh              # Kafka 3.9.1 with Envoy 1.33.2
./live.sh 3.8.1 1.34.1 # select a different pair
./matrix.sh            # all four pairs, both producer settings
```

Or open [Actions](https://github.com/ANRGUSC/kafka-envoy-mc/actions/workflows/check.yml) and inspect the live step and evidence artifact. A successful run requires the expected counterexamples as well as the positive checks.

The scripts download checksum-pinned binaries to the user cache. Allow about 1 GB for runtime downloads and extraction plus Rust build space. Use an isolated development machine with free loopback ports 19092, 29092, 39092 and 39093. Run one experiment at a time. All listeners are local, plaintext and temporary. Each run creates fresh broker storage and retains logs under `evidence/run.*`. The versions are experimental fixtures.

## What executes

```mermaid
flowchart LR
    A[Kafka Java client] --> B[Envoy TCP proxy]
    B --> C[Reply relay]
    C --> D[Kafka KRaft broker]
    D -->|Produce response| C
    C -->|Drop first reply and close| E[Producer retries]
```

1. [KafkaDecision.java](KafkaDecision.java) invokes Kafka storage's `ProducerStateEntry.findDuplicateBatch` on real in-memory batches before and after one append. [model.py](model.py) uses the two results as a lookup table during live checks. The fast standalone model uses the expected table. Both versions use a single producer identity, epoch and sequence number.
2. Stateright-Frontends supplies the finite graph to Stateright-TL. It replays returned traces against the transition function. A separate breadth-first walk over the same transitions checks graph sizes and extracts terminal record counts for the no-election, lost-reply scenario.
3. [Experiment.java](Experiment.java) creates a fresh topic per mode, calls send once with acks=all and one in-flight request, then reads the partition through the advertised Envoy listener. [Envoy](envoy.yaml) forwards actual TCP streams. The Java producer owns retries.
4. [relay.py](relay.py) matches Kafka correlation IDs per connection, saves the first Produce reply and closes that connection. Kafka's Java protocol parser checks that this was a successful append at offset zero. The script requires exactly one dropped and one forwarded Produce reply, reads every resulting payload and compares the count with the prediction.

## Reading the model

| Idempotence | Refresh after leader rejection | At most one append | Eventually succeeds | States / edges |
|---|---|---|---|---:|
| On | Yes | Verified | Verified | 32 / 43 |
| Off | Yes | Violated | Verified | 32 / 43 |
| On | No | Verified | Violated | 22 / 32 |
| Off | No | Violated | Violated | 22 / 32 |

Edges include terminal self-loops. In all four cases success implies an append, and a witness includes both a leader move and a lost reply. The checker prints the prefix and repeating cycle for each progress failure. See [sample output](sample.txt).

The model permits one clean leader move that preserves the log and sequence state, one lost reply, and an unbounded loop of retries on stale routes. Every other enabled operation makes progress. The deliberately stale policy illustrates the need for route refresh. The live producer has a finite retry budget.

**Scope.** The live experiment has one broker, one partition and one producer session. It validates the lost-reply case. Leader change and stale metadata are model-only. The checker abstracts TCP forwarding and scheduling. It does not explore Envoy's internal C++ state, a Kafka-aware rewriting filter, replication, crashes or arbitrary deployments. Agreement on these observations is evidence for this scenario, not a refinement proof or a general compatibility guarantee.

[setup.sh](setup.sh) pins Frontends at `1e12dfc`, which depends on Stateright-TL at `4542ae3`. See [live.sh](live.sh) for the release URLs and hashes.
