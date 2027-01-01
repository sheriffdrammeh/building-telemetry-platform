# ADR 003: Storage and dead letters

## Context

Event Hubs delivers at least once, so the consumer sees some messages twice. Every message must still be stored once, identified by its `message_key` ([ADR 001](adr-001-message-format-and-idempotency.md)). A rejected message must be kept, so that it can be examined and, after a fix, validated again.

## PostgreSQL

- **Version 18.** On 2026-12-15, Microsoft's [supported versions page](https://learn.microsoft.com/en-us/azure/postgresql/configure-maintain/concepts-supported-versions) listed 18 as the newest version of Azure Database for PostgreSQL Flexible Server outside preview. 19 is a preview, and not available in Sweden Central.
- **psycopg 3 without an ORM.** A handful of SQL statements do not justify a mapping layer. The `binary` package contains libpq, so its security fixes arrive with new psycopg releases, not with the base image.
- **Port 15432**, the same inside and outside Docker, because another local PostgreSQL often uses 5432.

## Storing each message once

A batch of up to 300 events is one transaction:

1. Insert the first message of each key with `ON CONFLICT DO NOTHING RETURNING`. The returned keys are new.
2. Read the stored rows of all other messages, and compare `measured_at` and the measurements. Equal means duplicate, and anything else is a conflict.
3. Insert rejected and conflicting messages into `dead_letters`.

The comparison uses validated values, so a resend with another number format or timezone is a duplicate. A conflict means that a device reused a sequence number. The row that was committed first stays, and the other message becomes a dead letter with the reason `message_key_conflict`.

**Two consumers with the same key.** This happens when a partition moves to another consumer. Under READ COMMITTED, PostgreSQL's default, the second insert waits for the first transaction:

- If the first rolls back, the second inserts its row.
- If the first commits, the second inserts nothing. Its next statement gets a new snapshot, sees the committed row and compares. This is why steps 1 and 2 are separate statements: one combined statement would use a snapshot from before that commit.

Both inserts are sorted by key, so two batches cannot deadlock on them.

## Dead letters

- **Identity:** `(namespace, event_hub, partition_id, event_sequence_number, enqueued_at)`. The emulator restarts its sequence numbers when it stops, while the database may survive. The enqueued time keeps those events apart. The reason code is not part of it, so one event never gives two rows, even if the validation changes between two deliveries.
- **Payload:** stored as bytes, at most 4,096. For a larger one, only its size, SHA-256 and first 256 bytes are stored.
- **A device that sends the same invalid message twice** creates two events, and therefore two rows.
- **Locally,** the namespace is the host name. An event read both from the host (`localhost`) and in kind (`eventhubs-emulator`) would give two dead letters.

## Replay

A replay repeats the original decision: with the stored authenticated identity, and against the original enqueued time. A message from a clock that was ahead does not become valid because time has passed. The dead letter never changes. Each attempt is a row in `replay_attempts`, committed together with the measurement. A rejected attempt can be repeated by a later run, and any other result is final.

| Reason code | Replayed | Why |
|---|---|---|
| `invalid_json` | Yes | The original bytes are stored, and the parser may have been wrong |
| `unsupported_schema_version` | Yes | The version may be supported by now |
| `schema_violation` | Yes | The rule may have been wrong |
| `out_of_range` | Yes | The limits may have been wrong |
| `future_timestamp` | Yes | Succeeds only if the allowed clock skew was changed |
| `identity_mismatch` | With a flag | It may be a spoofing attempt. The flag selects the rows, and the identity is still checked |
| `identity_error` | No | There is no authenticated identity to validate against |
| `payload_too_large` | No | The payload was not stored |
| `message_key_conflict` | No | The message was valid, and the stored row still wins |

A dry run uses a read-only transaction, so PostgreSQL itself refuses to write. If several dead letters more than 300 apart share a key, it reports each of them as new.

## Failures

The transaction commits before the checkpoint, so a checkpoint never covers uncommitted rows. When an attempt fails, the consumer retries the same batch and writes no checkpoint.

| Limit | Value | Reason |
|---|---|---|
| Connect | 5 s | Normally takes milliseconds |
| Statement | 10 s | Far more than 300 rows need. Also limits waiting for a lock |
| Dead network | 20 s | The server enforces the statement limit, which does not help when the network is gone |
| Idle in transaction | 15 s | If a node disappears, its locks must not block others for hours |
| Pause between attempts | 1 to 30 s, doubling | Shortened at random, so that 16 consumers do not return at the same moment |

**Heartbeat.** The consumer's own loop updates it after each completed attempt, also a failed one, because restarting a pod does not repair a database. The longest silence is 5 s to connect, five statements of 10 s and a pause of 30 s: 85 s. With up to 15 s for reading from a busy partition ([ADR 002](adr-002-consumer-scaling-and-liveness.md)) that is 100 s, well below the liveness limit of 240 s. A call that hangs, for example because the server is frozen but its connections stay open, stops the heartbeat. The pod is then restarted, and its new connection fails after 5 seconds instead.

**Permanent errors,** such as a missing permission, stop the consumer. A wrong password cannot be told apart from an unreachable server, so it is retried and logged.

**A connection lost during the commit** leaves the result unknown. The batch is retried, and whatever was stored is found to be a duplicate.

## Migrations

Numbered SQL files and a small runner. Alembic would add SQLAlchemy, which nothing else needs. Each file runs in one transaction, and changing an applied file is an error. The consumer only checks that the schema is recent enough.

- **Local:** `make up`.
- **kind:** the pods use the same database, and `make deploy` applies what is missing.
- **Azure pass:** a Job with its own identity, before each Helm upgrade.

## Roles and secrets

| Role | May |
|---|---|
| `telemetry_migrator` | Own and change the schema |
| `telemetry_consumer` | Select and insert measurements. Insert dead letters, but read only the columns that identify them |
| `telemetry_replay` | Select dead letters. Select and insert measurements and replay attempts |
| `telemetry_alerting` | Only the alert tables. See [ADR 004](adr-004-alerting.md) |
| `telemetry_api` | Select measurements, alert transitions and part of the alert state. See [ADR 005](adr-005-api.md) |

- Nobody except the owner can delete. Only `telemetry_alerting` can update, and only its two state tables. PostgreSQL lets every role create temporary tables by default, and that is revoked too.
- `make up` generates the passwords into `.secrets/postgres/`. Programs get the path of a file, never a password in an environment variable. Only the passwords of the two consumers and the API enter the kind cluster, each in its own Secret.
- libpq's own variable `PGHOSTADDR` would override the checked host, so emulator mode refuses to start when it is set.
- **Azure pass:** Microsoft Entra authentication with Workload Identity replaces the passwords, with `sslmode=verify-full`.

## Volume and cost

500 devices that send every 10 seconds give 500 × 8,640 = 4.32 million rows per day, and 129.6 million per 30 days.

Measured with `make benchmark` ([ADR 005](adr-005-api.md)) on 14.4 million rows:

| Part | Bytes per row | First measured | Per 30 days |
|---|---|---|---|
| Table | 109.2 | 109.6 | 14.2 GB |
| Primary key | 105.8 | 84.2 | 13.7 GB |
| History index, `(device_id, measured_at)` | 72.5 | 48.7 | 9.4 GB |
| **Total, as designed in this ADR** | **287.5** | **242.5** | **37.3 GB** |
| `sequence_number` added to the history index | +16.6 | – | +2.2 GB |
| **Total today** | **304.1** | – | **39.4 GB** |

**Why the first number was too low.** It was the growth caused by only 40,000 rows, 200 per device, in `make test-scaling`. The table grows evenly, so its size was right. The indexes do not:

- They are sorted by device, so new entries arrive in 500 places in the middle, not at the end. When a page there is full, PostgreSQL splits it into two halves. The device only continues in the second one, and the first stays half empty forever.
- With millions of rows, nearly all pages are such halves. Measured with `pgstattuple`, they are 51 to 52 % full.
- 200 rows per device do not even fill one index page. Most of the new entries went into free space that was already there, and that space did not count as growth.

The additional column is needed for devices whose clock stands still. ADR 005 explains why, and why the inserts are not slower.

**90 days take about 118 GB, or 110 GiB,** plus the write-ahead log.

### Retention

Measurements and dead letters are kept for **90 days, by `enqueued_at`**. A device controls `measured_at`, so it cannot be used. The job that deletes older rows is built in the Azure pass, with its own role. Until then, nothing is deleted. A device that resends a message after its row was deleted has it stored as new.

### Cost in Sweden Central

From Azure's [retail price API](https://prices.azure.com/api/retail/prices) on 2026-12-28, in USD per month of 730 hours, without high availability:

| Scenario | Storage | Compute | Total |
|---|---|---|---|
| **Proof of concept at its planned scale,** 500 devices and 90 days: 256 GiB | 35.05 | B1ms 14.53 | **49.58** |
| The same with more memory | 35.05 | B2s 29.05 | 64.10 |
| The same with dedicated CPUs | 35.05 | D2ds_v5 136.51 | 171.56 |
| At most 84 days of continuous operation: 128 GiB | 17.52 | B1ms 14.53 | 32.05 |

**500 devices need a disk of 256 GiB for 90 days.** The disk must stay below 80 %, because Azure makes the server [read-only](https://learn.microsoft.com/en-us/azure/postgresql/configure-maintain/concepts-storage) at 95 %, or when less than 5 GiB are free. The room in between must hold the write-ahead log, which grows when a checkpoint or a replica is slow, and the rows that a large delete leaves behind until vacuum has removed them.

| Disk | Full with the 110 GiB of 90 days | 80 % after | Storage per month |
|---|---|---|---|
| 32 GiB | Too small: read-only after about 22 days | – | 4.38 |
| 128 GiB | 86 %: too little room | 84 days | 17.52 |
| **256 GiB** | **43 %** | 167 days | **35.05** |

**Before that scale is reached,** in this order:

1. **Partitioning at 100 GB,** after about 76 days, so that old data is removed by dropping a partition instead of by a large delete.
2. **An alert at 80 % disk usage.** On a disk of 128 GiB it comes after about 84 days, and the answer is 256 GiB. Storage can grow, but never shrink, so a smaller disk is fine to start with.

As long as the simulator only runs during tests, neither is reached. Continuous operation must not start without both.

### Partitioning

Not now, but before continuous operation with 500 devices. Each device appends to its own part of the indexes, so inserts touch few pages, however large the table gets. Partition when the table and its indexes exceed **100 GB**, about 330 million rows, or when the daily delete takes more than an hour. 500 devices reach that after about 76 days, and 1,000 devices after about 38.

A unique constraint on a partitioned table must include the partition key. With `measured_at` in the key, a conflict in `measured_at` itself would go unnoticed. The move therefore needs a separate table `message_keys`, not partitioned by time, with the same primary key as today. Step 1 inserts there, and only new keys go to the partitioned table.

## Reading

- **History of one device:** a range of the index `(device_id, measured_at, sequence_number)`. The last column gives rows with the same time an order.
- **Latest value of one device:** the same index, read backwards, which stops at the first row.
- **Latest value of every device:** the lookup above for each device, which needs a list of devices. `SELECT DISTINCT device_id` over 100 million rows is slow, because it reads every entry. The API uses a recursive query that jumps from one device to the next in the same index. PostgreSQL 18's B-tree skip scan and a `devices` table were rejected. [ADR 005](adr-005-api.md) has the measurements.

## Consequences

- One slow batch delays all partitions of its consumer, because the SDK uses one thread. They share the same database, so little is lost.
- Measurements do not record their partition or offset, which would add bytes to every row for debugging alone.
- The result files and their volume are gone. Tests query the database instead.
