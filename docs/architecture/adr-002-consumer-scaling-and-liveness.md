# ADR 002: Consumer scaling and liveness

## Context

The consumer runs in Kubernetes and reads an event hub with 16 partitions. KEDA scales it on the number of unprocessed events, which it derives from the checkpoints. Nothing connects to the consumer, so a readiness probe would have no effect. What needs detecting is a consumer that hangs without crashing.

## Scaling

- **1 to 16 pods.** A partition has one reader per consumer group, so a 17th pod would get no partition. Rolling updates add no extra pods for the same reason. In Azure the limit is 8 as long as the database is a B1ms, which has too few connections for more ([ADR 005](adr-005-api.md)).
- **The threshold is 2,000 unprocessed events per pod.** KEDA measures from the last checkpoint. The consumer checkpoints every 100 events, so 16 partitions can show up to 1,600 events that are already processed. A lower threshold could scale up on that alone.
- **KEDA and the consumer must build the same checkpoint path.** If the namespace host differs, KEDA finds no checkpoint, counts every event as unprocessed and scales up. The ScaledObject still reports `Ready=True`; the only sign is a misleading error in the operator log. `make test-scaling` therefore checks the path first, and creates a deliberate mismatch to show the difference.
- **KEDA 2.21.0 in kind, 2.21.2 in Azure.** KEDA 2.21.1 and later request storage API version 2026-12-06, but Azurite 3.38.0 supports versions only up to 2026-10-06. 2.21.0 works, and its Event Hubs scaler files are identical to those in 2.21.2. It lacks three security fixes, so the versions are pinned in separate files: `deploy/kind/keda.mk` and `deploy/azure/keda.mk`. Remove the local pin once Azurite supports the newer API version.

## Liveness

The consumer touches a heartbeat file, and the probe checks its age. Only the consumer's own work touches the file. A timer thread would keep it fresh while the receiver hangs.

| State | What the SDK does | Heartbeat |
|---|---|---|
| 1. Owns partitions, no messages | Calls `on_events` with an empty list, about every 0.5 seconds per partition | From `on_events` |
| 2. Owns no partitions | Calls nothing, but lists the ownership records every 10 to 12 seconds | From that listing, **only while no partition is owned** |
| 3. Hangs | The receiver stops calling back while it owns partitions | None, so the file gets old |

Load balancing runs on another thread and continues when the receiver hangs. That is why it does not count while the consumer owns a partition.

A failed attempt to receive, to balance or to store also counts. Restarting the consumer would not repair an outage. A database call that hangs is state 3. [ADR 003](adr-003-storage-and-dead-letters.md) describes the retries.

**Trade-offs**

- The heartbeat shows that the receive loop runs, not that events arrive. If a connection dies without any error, `on_events` is still called. The number of unprocessed events shows that problem.
- State 2 relies on the SDK listing ownership in every round. This is verified for azure-eventhub 5.15.1 and must be checked when it is upgraded. If it stopped, idle consumers would be restarted, which is visible.

**Probe values**

| Value | Reason |
|---|---|
| Maximum age 240 s | The longest legitimate silence is 188 s: one checkpoint during a storage outage and then one busy partition. The checkpoint makes 4 attempts of 20 s to connect, plus up to 93 s of waiting between them, so 173 s. After that the consumer stops by itself. The busy partition adds up to 15 s, see below. A failing Event Hubs connection takes 1 s per attempt. A reassignment is covered by the load-balancing rounds, so the 60 s ownership expiry does not matter here. A database outage is silent for about 100 s at most, 85 s for the attempt and 15 s for a busy partition, and the heartbeat is updated between storing and checkpointing, so the two do not add up. |
| `periodSeconds` 30, `failureThreshold` 2 | The age limit already provides the patience. The second check only guards against a probe that fails by itself. |
| `initialDelaySeconds` 10 | Time for Python to start and replace the file of a previous container in the same pod. |
| Grace period after a failed probe: 10 s | A hung consumer cannot shut down cleanly. |

A hung consumer is restarted after about 5 minutes. That is slow on purpose: other pods take over its partitions after 60 seconds, and Event Hubs keeps the events. A storage server that accepts connections but never answers can exceed 240 seconds. The restart then costs some duplicates, but no events.

The alerting consumer has the same probe. [ADR 004](adr-004-alerting.md) has its calculation.

**One busy partition holds up the others**

The SDK visits the partitions in turn, from one thread. On each visit it reads up to `prefetch` events, and stops early when none arrives for `socket_timeout` seconds. While events keep arriving just in time, the visit goes on, the other partitions wait and the heartbeat stands still, for up to `prefetch` × `socket_timeout`.

Both consumers use **`socket_timeout` 0.05 and `prefetch` 300**. The SDK's defaults are 0.2 and 300.

| | 0.2 and 300, the defaults | 0.2 and 50 | 0.05 and 300 |
|---|---|---|---|
| Calculated limit for one visit | 60 s | 10 s | **15 s** |
| Longest silence with a failing checkpoint | 233 s | 183 s | **188 s** |
| Storage, 90 events per second: longest visit | 19 to 32 s | 3.3 to 3.8 s | **0.14 to 0.17 s** |
| The same: longest time between visits to a partition | 36 to 53 s | 12 to 13 s | **2.2 to 2.3 s** |
| Storage, 2,000 events waiting in one partition | 20 to 22 s | 122 to 123 s | **6 to 19 s** |
| Storage, 20,000 events waiting in all partitions | 11 to 29 s | 53 to 61 s | **20 s** (one run) |

**A `prefetch` of 50 was rejected.** Alerting used it at first. It limits the visit too, but also how much of a backlog is read per round. Each quiet partition costs a wait of `socket_timeout`, so a round over 16 partitions takes about 3 seconds with 0.2. One partition with a backlog then gets 50 events per round, about 16 per second. A shorter wait makes both the visit and the round shorter.

- **Backlog in the cluster:** `make test-scaling` drained 40,000 events in 63, 43 and 86 seconds with the defaults, and in 54, 56 and 56 seconds with 0.05. Most of that is the time until KEDA has started the pods.
- **CPU when idle,** per pod with 16 partitions: 0.6% of a core before and 1.0% now for storage, 1.1% and 1.3% for alerting.
- The measurements used one consumer against the local emulator, except for the cluster figures.

**To check in the Azure pass.** `socket_timeout` also limits writing to the connection, and the SDK warns that a low value can cause connection errors there. None occurred locally, but the network to Azure is slower than the one to the emulator:

- Look for connection errors in the logs of both consumers, idle and under load. Show the SDK's warnings during this check: the consumers normally hide them, and with them the connection errors that the SDK repairs by itself.
- Measure the CPU use of both consumers again.
- Measure the longest visit again. If 0.05 is too short, 0.1 gives a limit of 30 seconds, and a longest silence of 203.

**Shutdown**

- `terminationGracePeriodSeconds` is 90, more than the consumer's own 60 second shutdown timeout, so that it can write its last checkpoints.
- The pod sets `shareProcessNamespace`, so that Python is not PID 1. As PID 1 it ignored a SIGTERM that arrived while it was starting, and ran on for 91 seconds until it was killed. Now it stops within a second.

## Resources

Measured in kind:

- **Memory:** 45 to 50 MB, idle and under load. The request is 128 MiB and the limit 512 MiB. The SDK buffers up to 300 events per partition, so one pod with 16 partitions full of 256 KB messages could exceed the limit. Real messages are about 300 bytes. The pod would then be restarted, and continue from its checkpoint.
- **CPU:** about 1% of a core when idle. The request is 100m. There is no CPU limit, because throttling delays checkpoints and lease renewal just when there is a backlog.
- **A consumer without partitions uses a full core.** The SDK's receive loop does not sleep in that state. At most 16 pods means this is normally brief. The CPU requests of other pods still protect them.

## Consequences

- KEDA scales up during a database outage, because the number of unprocessed events grows. The extra consumers cannot help, but each uses only one connection.
- The consumer does not support cloud mode until the Azure pass. The chart can already configure Workload Identity, but the consumer needs a change to use it.
