# ADR 004: Alerting

## Context

The platform raises an alert when a room's CO2 stays high, and when a sensor stops reporting. Each opened and closed alert must be recorded exactly once, although Event Hubs delivers at least once. A crash, a restart or a moved partition must not lose an alert. Messages can be 15 minutes late, `boot_id` has no order, and a device's clock can be wrong ([ADR 001](adr-001-message-format-and-idempotency.md)).

## Where alerting runs

**A second consumer group, `alerting`,** with its own checkpoints, database role and deployment. It reuses the consumer of [ADR 002](adr-002-consumer-scaling-and-liveness.md) and [ADR 003](adr-003-storage-and-dead-letters.md), and replaces only what happens to a batch.

The alternative was to read the `measurements` table. That stops working whenever the storage consumer does, cannot tell a silent sensor from a silent consumer, and has no reliable order for finding new rows: `enqueued_at` is not the order of the commits.

## Late messages

**Messages are judged as they arrive.** A message is *in order* if it belongs to the current boot and has a higher `sequence_number` than any before it. Every other message is late: it shows that the device is alive, and does not affect CO2 alerts.

| | Waiting 15 minutes for late messages | On arrival |
|---|---|---|
| Same result as with all messages in order | Yes | No |
| Alert within 60 seconds | No | Yes, while the consumers run normally |

What this does not promise:

- A late message never opens, closes or corrects a CO2 alert. It can hide a dip in the level, but only one shorter than 2 minutes.
- If a device sends live data first and its backlog afterwards, a high period that is only in the backlog raises no alert. A backlog that is sent in order is evaluated normally.
- After a crash, a partition is free only after 60 to 72 seconds, and after any interruption the consumer first has to catch up. Alerts are then late, but not lost.

## Reboots

- **The boots are ordered by arrival.** An unknown `boot_id` becomes the current boot, and the previous one is remembered for 15 minutes as superseded. Its messages are late.
- **The guess can be wrong,** if every message from a short boot was late. The running boot is then ignored, but for at most 15 minutes: after that it is unknown, and becomes the current boot again.
- **An alert belongs to the device,** so it stays open across a reboot. The count of high minutes continues too, if `measured_at` still fits.

## The CO2 rule

| | Value | Reason |
|---|---|---|
| Open | Above 1000 ppm for 10 minutes | The guidance is about levels that are regularly exceeded, not about short peaks |
| Close | Below 800 ppm for 10 minutes | Outdoor air has about 420 ppm. 800 ppm needs about 50% more air per person than 1000 ppm, so it shows a real change |
| Longest gap between two messages | 2 minutes | Tolerates 11 missing messages. In the simulator, a room at 1100 ppm falls about 44 ppm in that time |

After a longer gap, or if `measured_at` does not increase, the count starts again. Silence therefore never closes an alert. A device whose clock stands still never raises one.

With 200 simulated sensors over 8 hours, the values crossed 1000 ppm 1,938 times, and this rule opened 234 alerts. The durations have not been tested in real rooms. A room that settles at 900 ppm keeps its alert open.

**1000 ppm indicates insufficient ventilation. It is not a health limit.**

- Folkhälsomyndigheten, [FoHMFS 2014:18](https://www.folkhalsomyndigheten.se/contentassets/641784832543443ea4eebe9b300c244e/fohmfs-2014-18.pdf): if CO2 regularly exceeds 1,000 ppm in normal use, this should be seen as an indication that the ventilation is not satisfactory. On 2026-12-28 it was in the agency's [list of current rules](https://www.folkhalsomyndigheten.se/publikationer-och-material/foreskrifter-och-allmanna-rad/foreskrifter-i-nummerordning/), and not among the repealed ones.
- Its [guidance on ventilation](https://www.folkhalsomyndigheten.se/regler-och-tillsyn/tillsynsvagledning-och-stod/halsoskydd-vagledning-och-tillsyn/vagledning-om-ventilation/) says that 1,000 ppm is not a limit for effects on health. It is used because people are the largest source of CO2 indoors.
- Arbetsmiljöverket, [general ventilation](https://www.av.se/en/indoor-environment/ventilation-and-air-quality/general-ventilation-and-air-quality/): CO2 can act as an indicator of whether the supply of outdoor air is sufficient.
- The occupational exposure limits in [AFS 2023:14](https://www.av.se/globalassets/filer/publikationer/foreskrifter/konsoliderade-foreskrifter/gransvarden-luftvagsexponering-arbetsmiljon-afs2023-14-konsoliderad.pdf) are much higher: 5,000 ppm over a working day, and 10,000 ppm for a short time.

## The offline rule

**A device is offline after more than 20 minutes without an event.** A message that is 15 minutes late and the interval of 10 seconds add up to 910 seconds. The rest is room for a reboot and for short interruptions.

- **Last seen** is the broker's `enqueued_at`, never the device's clock.
- **Every event with a trusted identity counts,** also a rejected one: the device is connected, and its data is in `dead_letters`. A device that sends only invalid data is therefore not reported as offline.
- **Monitoring starts** with the first valid message.
- **Decommissioning:** `python -m telemetry_pipeline.decommission` closes the open alerts, with the reason `decommissioned` as part of the recorded transition, and stops the monitoring. Nothing is deleted. A device that sends a valid message again is monitored again.

### A silent sensor or a silent consumer

Silence only counts while the consumer can prove that it has read everything. For each of its partitions:

1. Every 30 seconds, it asks the broker for the last sequence number, and notes the time.
2. When everything up to that number has been applied, all events until that time are known.
3. One transaction then moves `watched_until` to that time, and opens an alert for each device that has been silent for too long.
4. If `watched_until` had stood still for more than 3 minutes, the silence of all devices in the partition counts from now on (`watched_from`).

A consumer that is stopped, lags, is disconnected or cannot write never gets to step 3. So one rule covers all of these, and also a new owner: the times are in the database.

- An empty `on_events` call is not a proof. The SDK also makes it while its connection is being opened.
- **3 minutes** is more than a takeover after a crash needs, about 110 seconds. The events of the pause are read before anything is decided, and 910 + 180 seconds are still less than 20 minutes.
- **The cost:** after a longer interruption, a dead device is reported up to 20 minutes later. A silence that starts and ends during the interruption is never reported.
- If all devices of a partition become silent while Event Hubs still answers, all are reported. The platform cannot tell this apart from an IoT Hub outage.

### Which clock

The time is the enqueued time of the last event in the partition, plus the time that has passed since it arrived, on a clock that only measures durations. It can be behind the broker's clock, because delivery takes time, but not ahead of it. The time of day on the pod is never used, so a wrong one has no effect.

### Who decides

**Each consumer, for the partitions it owns.** It already has the position that the proof needs. A single evaluator or a scheduler would have to get it from all the others. During a handover two consumers can own a partition for a moment. The lock below makes them take turns.

## The question to the broker

The SDK's call has no time limit: against a frozen broker it did not return at all. It runs on a helper thread, and the receiver waits **at most 5 seconds** for it. While an abandoned call still hangs, no new one is made. After 10 minutes the consumer stops, so that the restart removes it.

- **Cost:** 447 ms per question (median of 64 against the emulator, at most 469 ms). For one pod with all 16 partitions this is 7 seconds of every 30. More pods share it.
- **Reusing a connection is not possible.** Each question opens its own. The SDK has a shared mode, but it is private, and creating a client with it fails in azure-eventhub 5.15.1. Measure the cost against Azure in the Azure pass.
- After a failed question, the consumer waits 30 seconds before asking again, so an outage does not hold up the messages.

## Exactly once

Each batch is one transaction:

1. Lock the row of the partition in `alert_partitions` with `SELECT ... FOR UPDATE`.
2. Skip every event up to the position in that row. Events that are delivered again thus change nothing.
3. Lock the rows of the devices, sorted by id.
4. Decide, and write the new state, the transitions and the new position.

The checkpoint follows after the commit, as in ADR 003.

**Two consumers.** The second one waits in step 1. Under READ COMMITTED it then gets the row as the first one left it, and each later statement has a new snapshot. It can never decide from the state before the first transaction. One lock per partition replaces an advisory lock for each of up to 300 devices. The locks in step 3 protect a device even if it appears in two partitions.

**The unique key** of a transition is `(device_id, alert_type, episode, transition)`. The episodes of a device are numbered, and the number comes from the locked row. The insert has no `ON CONFLICT`: a violation would mean that the locking is broken, so it stops the consumer instead of being hidden.

## Tables and role

| Table | Rows | `telemetry_alerting` may |
|---|---|---|
| `alert_transitions` | Two per episode | Select, insert |
| `alert_devices` | One per device | Select, insert, update |
| `alert_partitions` | 16 | Select, insert, update |

- **The history cannot be changed,** and nothing can be deleted.
- **The current state is updated in place.** As append-only rows it would grow by up to 4.32 million rows a day with 500 devices, as much as the measurements. Deriving it from the transitions is impossible: they do not say since when a level is high, or when a device was last seen.
- The role cannot read measurements or dead letters.

**Retention:** 90 days as in ADR 003, by `triggered_at`, but both rows of an episode are deleted together, 90 days after it was *closed*. `triggered_at` is the broker's time. The job is built in the Azure pass.

## Notifications

Not built yet. `alert_transitions` already is a **transactional outbox**: a transition is committed together with the state that caused it, so it is stored exactly once. A notifier will look for transitions without a row in a delivery table of its own, as `replay_attempts` does for dead letters. If it crashes after sending, and before it records that, it sends again. Delivery to the outside is therefore at least once, unless the receiver uses the unique key to ignore repeats.

## Liveness

Everything runs on the receiver's thread, so an evaluation that hangs stops the heartbeat. The probe then restarts the pod after about 5 minutes. An evaluation that never gets its proof is not a hang. It logs a warning after 5 minutes, and `watched_until` stands still.

The longest silence of the heartbeat, compared with the limit of 240 seconds:

| Part | Seconds |
|---|---|
| Failing database attempt: 5 to connect, 7 statements of 10, a pause of 30 | 105 |
| Question to the broker | 5 |
| **Sum,** although the heartbeat is updated between them | **110** |
| Reading from one busy partition, up to 300 events of 0.05 | 15 |
| Checkpoint during a storage outage, from ADR 002, after its own heartbeat | 173 |

Even the question, the reading and the checkpoint together, 193 seconds, stay below the limit.

## Catching up

How long one busy partition can hold up the others, and how fast a backlog is read, depends on two settings of the SDK. [ADR 002](adr-002-consumer-scaling-and-liveness.md) explains them. Alerting first used a `prefetch` of 50, which made it slow after an interruption. It now has the same settings as storage: `socket_timeout` 0.05 and `prefetch` 300.

Measured with one consumer that starts with a backlog, in three runs each. When it starts, a new device in each partition begins to send high values. The table has the longest time until such an alert was recorded:

| Backlog | | 0.2 and 50 | 0.05 and 300 |
|---|---|---|---|
| 2,000 events in one partition | Caught up after | 158 to 172 s | **25 to 27 s** |
| | Longest delay of a new alert | 159 to 174 s | **26 to 28 s** |
| 20,000 events in all partitions | Caught up after | 29 to 42 s | **25 to 26 s** |
| | Longest delay of a new alert | 30 to 43 s | **25 to 27 s** |

No alert was lost with either setting. A larger backlog takes longer, so the target of 60 seconds does not hold while the consumer catches up.

## Kubernetes

The same chart, as a second release with other values. A second chart would only repeat the probes and security settings. KEDA scales it from 1 to 16 pods with the same threshold. This is safe because everything that decides an alert is in PostgreSQL. In memory, a pod has only the question that it is asking.

## Open decision for the Azure pass

**The start position of a new consumer group.** `earliest` is the default, and would raise alerts for everything that the event hub still has, up to its whole retention period. **`latest` is the likely choice for alerting.** Its price is that nothing from before the first start is evaluated. A saved checkpoint always takes priority, so this only matters once per partition.

## Consequences

- A CO2 alert needs an unbroken series of in-order messages. A device that loses many messages is reported late or, in the worst case, not at all.
- Every event updates a row in `alert_devices`. The table stays small, and PostgreSQL cleans up the old versions, but a very long transaction elsewhere would make it grow.
- If the database is restored from an older backup, the checkpoints are ahead of `alert_partitions`. A partition is watched again after its next event.
