# ADR 005: Read-only API

## Context

A building owner needs the latest values of every sensor, the history of one sensor, and the open and past alerts. The API must stay fast with months of data, show nothing to a caller without permission, and run in kind now and in AKS later. It only reads.

## Framework

**FastAPI, with ordinary functions instead of async ones.**

| | FastAPI | Starlette alone |
|---|---|---|
| Extra packages, with the server, tokens and pool | 9 | 6 |
| Size of these, Linux arm64 | 3.9 MB | 2.4 MB |
| Validation and OpenAPI | From the same types | Written by hand, and can differ from the code |

- pydantic was already a dependency. The other 1.5 MB buy a description that cannot disagree with the validation.
- Two connections per pod for requests limit how much runs at once, so async database access would gain nothing, and need a second way to connect. Only the health checks are async, so that they answer even when every thread waits for the database.
- It is the same image as the consumers, with another command.

## Endpoints

| Path under `/api/v1` | Reads | Order |
|---|---|---|
| `/devices` | Memory, filled from `measurements`, and `alert_devices` for two extra fields | `device_id` |
| `/devices/{id}/measurements` | `measurements` | Newest `measured_at` first |
| `/alerts/open` | Memory, filled from `alert_devices`, and the row `opened` of each open episode in `alert_transitions` | Newest first |
| `/devices/{id}/alerts` | `alert_transitions` | Newest first |

- **Values use `measured_at`,** the device's clock: it says when the room had that value, and a late backlog cannot pose as the latest value. If a clock jumps back, the latest value stays old, and `last_seen_at` next to it shows that.
- **Alerts use the broker's clock,** except `condition_since` of `co2_high`, as in [ADR 004](adr-004-alerting.md).
- **`from` and `to` are required.** With a default of "now", the range would move between two pages.
- **Retention:** the API has no rule of its own. It returns what the retention job has not deleted ([ADR 003](adr-003-storage-and-dead-letters.md)). Both rows of an alert are deleted together, 90 days after it was closed, so an open alert always has its row `opened`.
- **Errors** are problem details (RFC 9457) without internal details or the value that was sent. `instance` is the id of the request, which is also in the log. That includes requests that never reach the application, such as malformed HTTP.

## Pagination

**Keyset pagination.** OFFSET would read and discard every earlier row. A cursor holds the position of the last row: base64 of, for example, `[measured_at, sequence_number, boot_id]`.

**It is not signed, because nothing depends on it.** The client repeats all parameters, and every request is authorized again. A query is `device AND range AND position before the cursor`, so the cursor only adds a condition. Any change to it returns a subset of what the same request returns without a cursor. Tests try this with altered cursors, also between two boots with the same time and the same sequence number, and for the lists in memory.

No row comes twice, because the key is unique and never changes. A row that arrives later, at a position that was already read, is missed until the next query.

**The history is ordered by `measured_at`, `sequence_number`, `boot_id`.** The first two are in the index.

### A clock that stands still

A device can send for weeks with the same `measured_at`. In 31 days, that is 267,840 rows with the same time. The index `(device_id, measured_at)` gives them no order, so every page read and sorted all of them: 61,000 pages, 0.4 s with warm caches, and about 8 minutes at 120 reads per second.

| Index for the history | Size compared with before | Per 30 days | A page of this device |
|---|---|---|---|
| `(device_id, measured_at)` | – | – | Reads all 267,840 rows |
| **`(device_id, measured_at, sequence_number)`** | +23 to 26 % | +2.2 GB | **107 pages, 0.1 ms** |
| `(device_id, measured_at, boot_id, sequence_number)` | +72 % | +6.4 GB | 105 pages, 0.1 ms |

- **The storage consumer is not slower.** With its own code, batches of 300 rows and 4.6 million rows in the table: 32,500 rows per second before and 34,400 with the chosen index. Single rounds were between 20,800 and 39,000, so the difference is noise.
- **The index alone was not enough.** The usual comparison `(measured_at, sequence_number, boot_id) < (…)` still read 13,000 pages in 328 ms for a page in the middle. PostgreSQL estimates it from `measured_at` alone, so rows with the same time as the cursor count as almost none. It expected 25 rows, found 133,920, and had chosen a plan that sorts all of them. Fresh statistics did not help.
- **So a later page has two queries:** first the rest of the rows with the time of the cursor, `measured_at = …`, and only if they do not fill the page, the older ones. No planner setting is needed. A test counts the pages, and fails with the old query.
- **Known limit:** a device that restarts all the time, with the same time and the same sequence number after each start, still has all these rows sorted for each page.

## Which devices are listed

**The devices are those that have measurements,** found with a recursive query that jumps from one `device_id` to the next in the index of the history. `alert_devices` is only joined for `last_seen_at` and `monitored`, which are null if alerting does not know the device. The API therefore does not depend on the alerting consumer to list a device that has data.

| Option | Measured | Why not |
|---|---|---|
| **Recursive query, then one lookup per device** | 14 million rows: 4 to 5 ms | Chosen |
| Only `alert_devices` | 14 million rows: 2 to 3 ms | Misses a device whose messages were only replayed, or that went silent before alerting first started |
| `SELECT DISTINCT` | 1 million rows: 59 ms | Reads the whole table |
| B-tree skip scan over the last hour | 1 million rows: 88 ms | Reads every row of that hour, and misses devices that are silent for longer |
| A new `devices` table | – | Another write for every batch, for about 2 ms |

With the 500 generated devices, neither source alone missed any. That says nothing about how often it happens. With 3 devices added that only a replay had stored, and 2 without stored measurements, `alert_devices` alone missed exactly those 3, and `measurements` alone those 2. (`make benchmark` reports one more for `alert_devices`: its device with the stopped clock, which it only stores in `measurements`.) **The chosen list does not show the second kind:** a device without stored measurements has no values to show. Its alerts are still visible.

## Lists in memory

**`/devices` and `/alerts/open` are answered from memory.** They cover every device, so with cold caches they need far more pages than any page limit allows: together 2,336 reads, or 19.5 s on the planned disk. Answered by a query, `/alerts/open` with 1,000 open alerts returned 503 after a restart with cold caches: it failed exactly when a whole building was offline. The devices need even more reads, 1,289.

- **One background thread per pod** reads both lists every 10 seconds, on a connection of its own. Only this connection has a statement timeout of 60 s. A request never waits for it.
- **`as_of`** in the answer is the database's time just before the lists were read. A new alert or value therefore appears up to about 10 seconds late.
- **A failed refresh keeps the previous lists.** Both are replaced together or not at all.
- **At most 5 minutes old.** After that, the answer is 503 with `Retry-After`. **Old alerts are worse than no answer:** a list without a new alert looks like good news, and a person or a program that reads it does not look at `as_of`. An error cannot be mistaken for "no alerts". 5 minutes cover a failover, or a restart with cold caches. The age is measured with a clock that only counts, so a wrong time of day on the pod has no effect.
- **No lists yet:** if a pod starts during an outage, it is not ready, and answers these paths with 503.
- **Authorization** applies to each request, as for a query. The lists contain every device, and `authorize()` decides which of them a caller gets.
- **Two pods can answer with a different `as_of`,** so a second request can show a slightly older state than the first. This is accepted: each answer is correct for its own `as_of`. The pages keep their guarantees, because a cursor is a position and not a page number, also if the next page comes from another pod.

**Later:** the consumer could store the details of an open alert in `alert_devices`. One small table would then answer `/alerts/open`, always with the current state. That is the better long-term solution, but it changes the alerting consumer, so it belongs in a later pass.

## Alerts of one device

An alert that began long before the range belongs to it if it was still open at its start. A search for such alerts would read every older alert of the device.

The episodes of one device and type are numbered, and never overlap ([ADR 004](adr-004-alerting.md)). **So only the last one of each type that began before the range can reach into it.** The query reads those that began in the range, plus this one per type. The index `(device_id, alert_type, triggered_at, id)`, only for the rows `opened`, finds both. It takes 16 MB for 163,040 alerts. A test compares the result with a search of everything, for random alerts and ranges.

## Authentication

**JWT bearer tokens, checked against the public keys of the issuer (JWKS).** Microsoft Entra ID will issue them in Azure. A static key would be simpler, but it never expires, does not say who is calling, cannot be replaced without an interruption and would have to be stored. Checking only at the ingress would leave the pods open to everything inside the cluster.

- **Accepted:** RS256 with an RSA key of at least 2,048 bits, exactly the configured issuer and audience, and `exp`, `nbf` and `sub` present, with 60 seconds of tolerance.
- **Permission:** the scope `Telemetry.Read` for a user, or the app role `Telemetry.Read.All` for an application.

| Situation | Behaviour |
|---|---|
| Normal | The keys are refreshed every hour, in the background. A request never waits for the issuer |
| The issuer is unavailable | Known keys stay usable for 24 hours after the last successful refresh. After that, 503 |
| An unknown key | Always 401. It also asks for a refresh, at most once a minute |
| A key was removed | Refused after an hour at most, or after 24 hours if the issuer is unavailable as well |

The hour and the 24 hours follow [Microsoft's guidance](https://learn.microsoft.com/en-us/entra/identity-platform/signing-key-rollover). PyJWT has a cache too, but it rejects expired keys during an outage, and holds a lock while it downloads.

**Locally,** `make deploy` creates a new key in `.secrets/issuer/`, and a small pod serves its public part. The tests create theirs in memory. Plain HTTP for the keys is only possible in emulator mode, with a local host name.

## Authorization

**This deployment has one tenant: every caller with the permission may read every device.** One function, `authorize()`, decides this for every request, also for the lists in memory. Everything after it takes its answer, never the id from the request.

**Multi-tenancy** would limit callers to some buildings. It needs a table of devices per building, a table of callers per building, and someone who maintains both. None of that data exists, so building it now would mean guessing. Later, only `authorize()` changes, because every query and both lists already apply its answer. A device that is not allowed then looks the same as one that does not exist.

## Database access

The role `telemetry_api` may select `measurements`, `alert_transitions` and `schema_migrations`, and seven columns of `alert_devices`. It has no access to `dead_letters`, `replay_attempts` or `alert_partitions`, and cannot write.

| Limit | Value |
|---|---|
| Connections per pod | 3: 2 for requests, 1 for the lists |
| Statement | 3 s, and 60 s only for the lists |
| Waiting for a connection | 2 s, and at most 20 requests per pod |

**Connections.** A B1ms allows 50, of which [Azure reserves 15](https://learn.microsoft.com/en-us/azure/postgresql/configure-maintain/concepts-limits):

| | 16 pods per consumer | 8 pods per consumer |
|---|---|---|
| Two consumers, one connection per pod | 32 | 16 |
| API: (2 pods + 1 new + 1 stopping) × (2 + 1) | 12 | 12 |
| Migrations and one tool | 2 | 2 |
| **Total, of 35** | **46** | **30** |

So `deploy/azure` limits each consumer to 8 pods. That belongs to the B1ms: a B2s allows 414, and the limit must then be raised to 16. The role has `CONNECTION LIMIT 12`, so the API cannot take the connections of the consumers.

**When the database is down,**

- the lists in memory are still served, for 5 minutes at most.
- all other requests for data get 503 after 2 seconds at most, and work again with the first request after it returns. By default, the pool would wait up to 5 minutes between two attempts.
- **liveness** only shows that the process answers. A restart would not repair the database.
- **readiness** becomes true once the schema, the token keys and the lists were good, and stays true. A release that cannot work never replaces one that does, and an outage does not take running pods out of service. A pod that starts during an outage waits.
- If the server is frozen, but its connections stay open, up to 2 requests per pod hang until it continues. All others get 503.

## Abuse

- **Limits:** 100 rows per page for the history, 50 for the alerts of one device, 1,000 for the lists in memory; 31 days of history, 92 days of alerts. Unknown parameters are refused, so that a misspelled one is noticed. No endpoint reads a body.
- **Headers:** the head of a request, which is the request line, all headers and the empty line, can have **exactly 16,384 bytes, counted as received.** One byte more gives 431, whether it arrives in one read or in many, and also for a second request on the same connection. h11's own limit only applies to incomplete heads, and let 256 KB pass in one read. A small subclass of uvicorn's protocol checks it before parsing.
- **No CORS,** because there is no client in a browser, and no documentation page, because it would load scripts from another site.
- **Rate limiting belongs in front of the API, in Azure.** Counters in each pod do not add up, and a flood should be stopped before it costs a signature check.

## Performance

`make benchmark`, on a MacBook with 8 cores: 500 devices for 3 days, 5 of them for 31 days, and one whose clock stands still for 31 days. 14.4 million rows, stored in the order of arrival, and 1,000 open alerts. Whole HTTP requests, one API process, warm caches, in milliseconds:

| Request | 1 client: p50 | p95 | 10 clients: p50 | p95 | Target for that |
|---|---|---|---|---|---|
| All devices | 2.3 | 2.4 | 21.4 | 39.8 | 150 |
| Devices, page 2 of 250 | 1.6 | 2.0 | 12.9 | 16.9 | 150 |
| History, 100 rows, page 1 | 2.5 | 2.7 | 11.7 | 17.4 | 100 |
| The same, page 2 | 2.9 | 3.3 | 12.8 | 16.8 | 100 |
| The same, 23 days back | 2.9 | 3.7 | 12.5 | 17.5 | 100 |
| Stopped clock, page 1 | 2.4 | 3.1 | 11.4 | 15.9 | 100 |
| Stopped clock, in the middle | 2.5 | 3.4 | 11.7 | 16.0 | 100 |
| Open alerts, 100 of 1,000 | 1.0 | 1.3 | 6.5 | 8.2 | 50 |
| Alerts of one device, 90 days, page 1 | 3.1 | 4.0 | 10.7 | 14.0 | 50 |
| The same, page 2 | 2.7 | 3.5 | 10.8 | 13.0 | 50 |

The refresh of both lists takes 24 ms (p95 36 ms), with a new connection each time. PostgreSQL needs about 0.1 ms for a page of the history. The rest is Python: with 10 clients, the requests mostly wait for the one process.

**What can differ with 129.6 million rows:** the indexes may get one level deeper, which costs one more page per lookup. The important difference is that the data no longer fits in memory.

### Cold caches

After a restart of the database, every page comes from the disk. 500 devices send in turn, and about 75 rows fit on a page of the table, so the next row of the same device is about 7 pages further on. **Each row of the history therefore costs one read.**

The calculation uses a disk of 32 GiB, for which Azure guarantees [120 reads per second](https://learn.microsoft.com/en-us/azure/virtual-machines/disks-types). The disk of 256 GiB that [ADR 003](adr-003-storage-and-dead-letters.md) plans for 90 days has 1,100, but the page sizes must not depend on that. The limit is **2 s**, which leaves room below the statement timeout of 3 s.

| Page | Reads | At 120 per second |
|---|---|---|
| History, 1,000 rows, the first design | 1,014 | 8.4 s |
| History, 150 rows | 189 | 1.6 s |
| **History, 100 rows: the maximum** | 101 rows + 37 for the index and for planning = 138 | **1.15 s** |
| **Alerts, 50 per page: the maximum** | 51 beginnings + 50 ends + 34 = 135 | **1.1 s** |
| Alerts, if both types fill the page and no two rows share one | 2 × 51 + 2 beginnings + 53 ends + about 40 = 197 | 1.6 s |

**Why not 150 rows for the history:** the refresh of the lists can use the disk at the same time. In that case, 150 rows took 2.9 s, and 100 rows 2.0 s.

**Measured,** with PostgreSQL limited to 120 reads per second by Docker, each line after a restart with empty caches. The time includes connecting, which also reads some pages:

| Endpoint | Worst case | Reads | Calculated | Measured | Limit | |
|---|---|---|---|---|---|---|
| `/devices`, `/alerts/open` | From memory | 0 | – | 0.0 s | 2 s | Pass |
| Refresh of both, in the background | 500 devices, 1,000 open alerts | 2,336 | 19.5 s | 11.2 s | 60 s | Pass |
| `/devices/{id}/measurements` | 15 days back | 138 | 1.1 s | 1.4 s | 2 s | Pass |
| | A later page | 132 | 1.1 s | 1.3 s | 2 s | Pass |
| | Stopped clock, first page and middle | 138 | 1.1 s | 1.4 s | 2 s | Pass |
| `/devices/{id}/alerts` | Full page, one type | 135 | 1.1 s | 1.5 s | 2 s | Pass |
| | Later page, both types | 99 | 0.8 s | 1.2 s | 2 s | Pass |
| | Empty page, 5,040 older closed alerts | 45 | 0.4 s | 0.7 s | 2 s | Pass |
| | Open for 83 days | 33 | 0.3 s | 0.7 s | 2 s | Pass |

The refresh is faster than calculated, because the operating system reads neighbouring pages together.

**The first HTTP request after such a restart,** with the API running and its refresh using the same disk, always got 200: after 2.2 s for the history and the alerts of one device, and at once for the lists in memory.

Bursts of up to 3,500 reads per second are possible on this disk after a quiet period, but not guaranteed, so nothing here counts on them.

## Kubernetes

**A chart of its own.** The consumers' chart is made of KEDA, a heartbeat file and pods that nobody connects to.

- **2 pods, without an autoscaler.** The database is the likely limit, and each pod takes connections. If CPU becomes the limit, scale on that, and calculate the connections again.
- **Memory:** 66 to 69 MiB per pod in kind, with both lists in memory. The request is 128 MiB and the limit 256 MiB.
- **In kind,** it is reached with `kubectl port-forward`.

## Logging

One line of JSON per request: request id, method, path template, status, duration, caller and, for an error, the reason. The caller is the `sub` of the token, which differs per application in Entra. It is still personal data, so these logs must not be kept without a limit.

Never logged: the token, the real path, the query string, or the message of an unexpected exception, which can quote a value. The access log of the server is off, because it prints the query string.

## Open decisions for the Azure pass

1. **The largest pages of the history and of the alerts.** 100 and 50 are calculated for 120 reads per second. Measure with a cold cache on the real disk. If p95 leaves the same margin, below 2 s against a timeout of 3 s, the limits may be raised. The margin itself must not shrink.
2. **The refresh of the lists with a cold cache,** in the same way, and how long a pod needs to become ready then.
3. **An alert at 80 % disk usage, and partitioning,** before continuous operation ([ADR 003](adr-003-storage-and-dead-letters.md)).
4. **The ingress,** with TLS, HSTS and rate limiting.
5. **Cloud mode,** with Entra authentication for the database. The API exits with an error until then.

## Consequences

- All values of 30 days need 2,592 requests for one device. Averages per hour would fix that, and are not built.
- After a key was removed in an emergency, its tokens work for up to an hour.
