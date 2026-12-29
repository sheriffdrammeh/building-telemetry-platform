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

- Nobody except the owner can delete. Only `telemetry_alerting` can update, and only its two state tables. PostgreSQL lets every role create temporary tables by default, and that is revoked too.
- `make up` generates the passwords into `.secrets/postgres/`. Programs get the path of a file, never a password in an environment variable. Only the passwords of the two consumers enter the kind cluster, each in its own Secret.
- libpq's own variable `PGHOSTADDR` would override the checked host, so emulator mode refuses to start when it is set.
- **Azure pass:** Microsoft Entra authentication with Workload Identity replaces the passwords, with `sslmode=verify-full`.

## Volume and cost

500 devices that send every 10 seconds give 500 × 8,640 = 4.32 million rows per day, and 129.6 million per 30 days.

Measured with `make test-scaling`, as the growth caused by 40,000 rows from 200 devices:

| Part | Bytes per row | Estimated before | Per 30 days |
|---|---|---|---|
| Table | 109.6 | 109 | 14.2 GB |
| Primary key | 84.2 | 58–78 | 10.9 GB |
| Index `(device_id, measured_at)` | 48.7 | 40–54 | 6.3 GB |
| **Total** | **242.5** | 207–241 | **31.4 GB** |

90 days take about 94 GB, plus room for the write-ahead log. The primary key is larger than estimated. 40,000 rows only roughly predict 100 million: how full the index pages are depends on the number of rows per device and boot, so measure again with real data.

### Retention

Measurements and dead letters are kept for **90 days, by `enqueued_at`**. A device controls `measured_at`, so it cannot be used. The job that deletes older rows is built in the Azure pass, with its own role. Until then, nothing is deleted. A device that resends a message after its row was deleted has it stored as new.

### Cost in Sweden Central

From Azure's [retail price API](https://prices.azure.com/api/retail/prices) on 2026-12-28, in USD per month of 730 hours, without high availability:

| Scenario | Storage | Compute | Total |
|---|---|---|---|
| **Proof of concept:** 32 GiB | 4.38 | B1ms 14.53 | **18.91** |
| Proof of concept with more memory | 4.38 | B2s 29.05 | 33.43 |
| **500 devices all the time, 90 days:** 128 GiB | 17.52 | B2s 29.05 | **46.57** |
| The same with dedicated CPUs | 17.52 | D2ds_v5 136.51 | 154.03 |

**Start with the proof of concept.** In Azure, the simulator only runs during tests, so the volume for 90 days never arises. Start with a 32 GiB disk, and grow it only when measurements show the need: storage can grow, but never shrink. The volumes above are for continuous operation, and 32 GiB holds about a month of that.

### Partitioning

Not now. Each device appends to its own part of the indexes, so inserts touch few pages, however large the table gets. Partition when the table and its indexes exceed **100 GB**, about 410 million rows, or when the daily delete takes more than an hour. 500 devices stay just below that with 90 days of data, and 1,000 devices pass it after about 48 days.

A unique constraint on a partitioned table must include the partition key. With `measured_at` in the key, a conflict in `measured_at` itself would go unnoticed. The move therefore needs a separate table `message_keys`, not partitioned by time, with the same primary key as today. Step 1 inserts there, and only new keys go to the partitioned table.

## Reading

- **History of one device:** a range of the index `(device_id, measured_at)`.
- **Latest value of one device:** the same index, read backwards, which stops at the first row.
- **Latest value of every device:** the lookup above for each device, which needs a list of devices. `SELECT DISTINCT device_id` over 100 million rows is slow, because it reads every entry. Two options, to be measured in the API pass:
  - PostgreSQL 18's **B-tree skip scan**, which can use this index for a condition on `measured_at` without one on `device_id`. Whether it helps to list the devices must be shown by the query plan.
  - A **`devices` table**. It is small and exact, but something has to maintain it, and the consumer may not update rows.

## Consequences

- One slow batch delays all partitions of its consumer, because the SDK uses one thread. They share the same database, so little is lost.
- Measurements do not record their partition or offset, which would add bytes to every row for debugging alone.
- The result files and their volume are gone. Tests query the database instead.
