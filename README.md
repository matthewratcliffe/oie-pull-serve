# Pull-serve Connector — OIE engine extension

For systems that **pull** their data instead of being sent it. link-trak prepares a batch and sends it to
the engine; the engine keeps it and serves it when the other system calls. Two connectors:

- **Pull-serve** (destination) files the message in a persisted ledger as a named batch on a named queue.
  Queueing is idempotent on (queue, batch id).
- **Pull-serve Listener** (source) is the HTTP endpoint the pulling system calls. `GET` returns the next
  batch, `GET` with an id replays an earlier one, `POST` to the id's `ack` path confirms one. When delivery is
  confirmed it calls link-trak back (`POST {server}/api/oie/callback/{identifier}`), so link-trak's
  **Mark as sent** runs only after the other system has the data.

The shape comes from East Kent's Unit4 ABW feed: ABW calls `GET /abworder` and `GET /abwgoodsrec` for XML of the
unsent batches, replays one with `GET /abworder/{transactionId}`, and tags a batch with a `TRANSACTION_ID`
header. Today HRS marks the rows sent while reading, before the response reaches ABW. This pair keeps that
behaviour available as **Mark served when read (legacy)** and adds real acknowledgement.

Built for OIE 4.6.0. Nothing third-party is bundled: the destination and the ledger use the engine's own
database connection, the callback uses the JDK's `java.net.http` client, the listener uses the Jetty already
in the engine's `server-lib`.

```
link-trak --HTTP to OIE--> Link-trak Listener -> [channel] -> Pull-serve   (queues batch, answers ACK)
                                                                  |
                                                         PULLSERVE_BATCH ledger  (engine database)
                                                                  |
ERP --GET /abworder--> Pull-serve Listener  <---------------------+
ERP --POST /abworder/{id}/ack-->                (Queued -> Served -> Acknowledged)
                        |
                        +--> POST /api/oie/callback/{identifier}  --> link-trak: Wait for ... then Mark as sent
```

## Install

```
./build.sh
cp dist/pullserve-0.1.0.zip <engine>/extensions/
docker compose up -d --force-recreate engine
./scripts/oie-check-extensions.sh "Pull-serve" "Pull-serve Listener" "Pull-serve Connector Service Plugin"
```

Or install the zip from the Administrator (**Extensions - Install Extension**) and restart the engine. The
**Pull-serve Connector Service Plugin** must stay enabled: it registers the connectors' classes with the engine's
XStream allowlist, without which every channel using them is stored as an invalid channel.

Two channels are normal: one with a **Link-trak Listener** source and a **Pull-serve** destination (queues what
link-trak sends), and one with a **Pull-serve Listener** source (serves it). The second channel needs a
destination to save; the null sender is enough.

## Pull-serve (destination) settings

| Field | Default | |
| --- | --- | --- |
| **Queue Name** | empty | Required. The listener route that serves this queue uses the same name. Template allowed. Letters, digits, `.` `:` `_` `-`, up to 100. |
| **Batch ID** | `${linkTrakIdempotencyKey}` | The id the batch is served, replayed and acknowledged under; returned in `TRANSACTION_ID` and echoed in the callback. Blank or unresolved gives an id derived from the channel and message id, so it is the same on every retry. Same rules as the queue name. |
| **Content Type** | `application/xml` | Served with the batch. |
| **Charset** | `UTF-8` | |

Answers: a new batch is `SENT` with `{"queue","batchId","state":"queued","duplicate":false}`; a batch id already on the
queue is `SENT` with `"duplicate":true` and nothing is added (the stored batch is not overwritten). A ledger
failure is `QUEUED` (retried from the destination queue); a bad queue name or batch id is `ERROR`. The connector
map gets `pullServeQueue` and `pullServeBatchId`.

## Pull-serve Listener settings

| Field | Default | |
| --- | --- | --- |
| **Host / Port** | all / `8086` | The socket. Plain HTTP: terminate TLS in the nginx proxy (see the mirth stack's README). |
| **Routes** | `/serve queue-name` | One per line: `/path queue [link-trak-callback-identifier]`. `#` starts a comment. Longest path wins. A queue's routes must agree on the callback identifier. No identifier, no callback. |
| **Expected Auth** | `API key` | `None`, `API key` (`X-Api-Key`) or `Basic`. Failure answers 401. `OPTIONS` answers 204 without auth. |
| **Counts as delivered** | `Explicit acknowledgement (POST)` | See below. |
| **Serve again after (min)** | `60` | Explicit mode: an unacknowledged batch is served again, same id, after this long. |
| **Replay Retention (days)** | `30` | Delivered batches are deleted after this. Never a batch that is unserved, unacknowledged (explicit modes) or still owes its callback. |
| **Default Content Type / Charset** | `application/xml` / `UTF-8` | When the batch carries none. |
| **Empty Queue Status / Body** | `204` / empty | Or `200` with a body such as an empty XML document. |
| **Record each call as a channel message** | on | Each serve, replay and ack is dispatched into the channel as a small JSON message, so the OIE message log shows who pulled what and when. A failure here never fails the call. |
| **Idle Timeout** | `30000` | |

### Callback to link-trak

| Field | Default | |
| --- | --- | --- |
| **Server URL** | `https://` | link-trak base address. |
| **Auth Type** | `HMAC signature` | The same five modes as the Link-trak Sender, chosen to match the link-trak OIE callback step's auth mode: `None`, `API key` (`X-Api-Key`), `HMAC signature` (`X-LinkTrak-Signature: sha256=<hex>`), `mTLS client certificate` (key store loaded at start), `OAuth2 bearer token`. |
| **API Key / HMAC Secret / Bearer Token / Key Store, Password, Type** | | Secrets are stored in the channel XML like any connector password; use configuration map values (`${pullserve_hmac}`) to keep them out of exports. |
| **Callback Timeout** | `30000` | |

All text fields accept `${...}` values, resolved when the channel deploys.

### Endpoints

| Request | Answer |
| --- | --- |
| `GET {path}` | The next batch: `200`, the stored content type, the payload, headers `TRANSACTION_ID: {batchId}`, `X-PullServe-State`, `X-PullServe-Serve-Count`. Nothing queued: the configured empty answer. A `TRANSACTION_ID` request header is recorded and echoed in the callback. |
| `GET {path}/{batchId}` | Replays a batch that has been served, without changing its state. `404` for an unknown id **and** for a batch still queued (it is not a previous batch). |
| `POST {path}/{batchId}/ack` | `200` acknowledged, or `200` already acknowledged (idempotent); `404` unknown; `409` not yet served. |

### When a batch counts as delivered

| Mode | Served means | Delivered when | Callback |
| --- | --- | --- | --- |
| **Mark served when read (legacy)** | read once, never again | the moment it is read | state `served`, straight away |
| **Explicit acknowledgement (POST)** | leased to the caller | `POST {path}/{id}/ack` | state `acknowledged`. An unacknowledged batch is served again after the delay, so a lost response is not a lost batch. |
| **Acknowledge on the next call** | leased to the caller | the caller's next `GET {path}` | state `acknowledged`, for each earlier served batch. For callers that cannot POST. |

Legacy mode is no safer than today's HRS behaviour (a lost response loses the batch for the caller; replay by id
is the recovery), but link-trak is no longer told "sent" until the batch has actually left.

### The callback

`POST {Server URL}/api/oie/callback/{identifier}`, `Content-Type: application/json`, `Idempotency-Key: {queue}:{batchId}:{state}`:

```json
{"source":"pull-serve","queue":"ABW_ORDERS","batchId":"3f2a...","state":"acknowledged",
 "queuedAt":"2026-12-08T01:00:00Z","servedAt":"2026-12-08T01:05:00Z","acknowledgedAt":"2026-12-08T01:05:02Z",
 "serveCount":1,"clientTransactionId":null,"channelId":"...","messageId":42}
```

2xx settles it. Anything else (or no connection) is retried with a delay doubling from 5 s to 15 minutes, for as
long as it takes: a wrong credential or path is fixed by an operator, after which the callback must still go. The
first failure and every tenth raise an engine error event. The callback is owed from the moment the state
changes, kept in the ledger, so it survives a restart and is sent once however many nodes run.

## The ledger

A table, `PULLSERVE_BATCH`, created on first use in **the engine's own database** through the engine's connection
pool (`DonkeyConnectionPools`). PostgreSQL, MySQL, SQL Server and Derby column types are chosen from the engine's
database type; the SQL is otherwise plain. One row per batch: queue, id, state (`QUEUED`, `SERVED`,
`ACKNOWLEDGED`), content type, payload, times, serve and replay counts, the caller's transaction id, and the
callback state (`NONE`, `PENDING`, `DONE`, with attempts, lease and last error). Query it directly when diagnosing.

Why this and not something else the engine offers:

- **The channel's own message store** (`D_M*` tables) is per `SERVER_ID`: a queued message belongs to the node that
  took it, and a dead node strands it. Its state cannot be changed by another node.
- **The `CONFIGURATION` key/value table** has no compare-and-set, and is the wrong place for payloads.
- **Global and channel maps** are per JVM. **Files** are not shared between pods.
- **The engine database** is already shared by every node, already backed up, already restored with the rest.

Payloads are stored in clear in this table: the engine's message-content encryption does not cover it. Treat it
like the message store (the same database, the same access controls, the same backups). Retention bounds how long
delivered payloads stay.

## Several engine nodes

Built for the three-pod PostgreSQL layout in the mirth stack's `docs/multi-pod.md`.

- Every state change is **one UPDATE guarded by the state the caller read** (`WHERE state = ? AND serve_count = ?`).
  Two nodes racing for the oldest batch cannot both win; the loser takes the next batch or answers empty.
- Queueing is a primary key insert: a retried message, or the same batch sent through two nodes, adds one batch.
- The callback uses a **lease** (`CALLBACK_LEASE_UNTIL`) taken with the same kind of guarded update. One node sends;
  if it dies, the lease lapses and another sends. The Idempotency-Key lets link-trak recognise the rare repeat.
- Each node's listener and sweeper run independently; any node can serve any batch, so a load balancer needs no
  stickiness. The channel can be deployed on every node.

## Building

`./build.sh` - no local JDK needed. It extracts the engine jars from `oie/engine:4.6.0`, compiles with
`eclipse-temurin:21-jdk`, runs the unit tests in `test/` (route parsing, path matching, credentials, the callback
URL and body, backoff, and the ledger rules - queueing, serving, replay, the three acknowledge modes, redelivery,
callback leases, purge, and the lost race - against an in-memory ledger and, when an H2 jar is in
`build/test-libs/`, against the JDBC ledger on H2 including two nodes sharing a database), proves both properties
classes round-trip through the engine's XStream, checks the metadata XML, and writes `dist/pullserve-<version>.zip`.
`SKIP_SELF_TESTS=1` skips the tests and round-trip.

## Limitations

- No web administrator panel; configure in the desktop Administrator.
- The listener does not serve TLS itself and does not check client certificates; put nginx in front.
- One consumer per queue is assumed in **Acknowledge on the next call** mode.
- Oracle gets a `CLOB` payload column but is untested.
- A queued batch that nobody ever pulls stays queued: there is no expiry alert yet.
- The HTTP handlers are covered by the engine, not by unit tests here; the rules they call are tested.
