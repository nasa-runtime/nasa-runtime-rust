# Share RedisJob and idempotent counters across Java, Rust and Go

[中文](redis-interop.md) | [English](redis-interop.en.md)

A Java service can submit a settlement request, a Rust service can retry it, and a Go service can process it. The three clients share job records and counter receipts through the same Redis deployment. Each process manages its own connections, business handlers and shutdown.

| Operation | Shared identity | What to expect on retry |
| --- | --- | --- |
| Trigger a manual job | Source, namespace, definition and `requestId` | The same Run ID and original payload while the deduplication record exists |
| Change a balance or ranking | Counter family, key, field or member bytes, and `nonce` | The first result while its receipt is valid, even after independent changes |
| Execute an ordinary job | Matching Worker, definition and payload contract, plus a valid lease and token | Delivery can recur after a process exits. Make external effects idempotent. |

## Choose the runtime and owner

| Client | Submit or inspect work | Run handlers |
| --- | --- | --- |
| Java | Add `io.github.nasa-runtime:nasa-redis:2.0.4`. Use an existing `RedisJobScheduler` or register on a short-lived scheduler as below. | In Spring, enable `@EnableRedis` and `@EnableRedisJob`, set `nasa.redis.job.enabled=true` and specify a `qualifier` on every job. Spring owns shutdown. |
| Rust | Enable `redis-job` on `nasa` 2.0.8. Get the control and query handles from Application after Ready. | Use `#[nasa::application("redis-job")]` for managed jobs. A standalone owner can enable `job` on `nadis` 2.0.3, import `nadis::job` and keep the handle returned by `start` until shutdown. |
| Go | Resolve the source in `nasa/nadis/job`, confirm its layout and register the definition before `ManualFire`. | Start a node with the matching handler. Stop admission and wait for work to finish before closing the client. |

Execution requires a compatible live executor somewhere in the deployment. The three clients communicate through Redis. Each process uses its own runtime and only registers the worker capabilities it can execute.

## Trigger a manual RedisJob

Each example submits the same request. Send it from one client and retry from either of the others. Allocate a fresh `requestId` for a separate settlement. Register definitions once at startup and reuse the prepared objects.

- Point all clients at the same Redis database or cluster. Use source `primary`, namespace `billing`, protocol value `1`, 64 schedule shards, 32 Fanout buckets, dispatch group `redis-job-executor` and `SHARDED` notifications. Give each instance a distinct identity. On a layout conflict, stop writing and check the configuration. Preserve the existing marker.
- Set the name, Worker and schema ID to `wallet-sweep`. Use a manual trigger, contract revision `1` and JSON. The request ID is `settle-42` and the payload is `{"account":"42"}`. Preserve string types for identifiers, especially beyond the safe JSON integer range.
- A created or adopted Run confirms submission. Follow its Run ID to check completion, executor heartbeats, Stream backlog and lease recovery. On a lost response, retry with the same source, definition, request ID and payload. Check durable state when a definition conflicts, is paused or has been deleted.

### Java

Use the types in `io.github.nasaruntime.redis.cache.redis.job` and `java.util.Map`. This method body returns a `String`. Supply a connected `RedisProxy("primary", template)` as `proxy` and a `RedisJobHandler` as `handler`. This short-lived scheduler registers and submits work. An existing executor handles delivery.

```java
var properties = new RedisJobProperties();
properties.setNamespace("billing");
try (var scheduler = new RedisJobScheduler(proxy, properties)) {
    var definition = RedisJobDefinition.builder()
            .name("wallet-sweep")
            .worker("wallet-sweep")
            .contract(1, "wallet-sweep", RedisJobWireCodec.JSON)
            .build();
    scheduler.register(definition, handler);
    String runId = scheduler.triggerJson("wallet-sweep", "settle-42", Map.of("account", "42"));
    return runId;
}
```

For Spring, use `@EnableRedisJob`, `nasa.redis.job.enabled=true` and `nasa.redis.job.namespace=billing`. Once `@RedisJob` registers the same contract, obtain the managed scheduler with `RedisJobSchedulers.scheduler("primary")` and call `triggerJson`. Avoid duplicate registration and leave the managed scheduler open between requests.

### Rust

Enable `redis-job` on `nasa`. Supply a connected `client`, a unique `instance_id: String` and an async `handler` taking a `JobContext`. Start once, retain the running handle until shutdown and use `control` for subsequent requests.

```rust
use nasa::redis::job::{
    JobConfig, JobDefinition, JobPayload, JobWireCodec, RedisJobPlan, RedisJobSources,
};

let definition = JobDefinition::builder("wallet-sweep")
    .qualifier("primary")
    .worker_name("wallet-sweep")
    .schema_id("wallet-sweep")
    .manual()
    .build()?;
let config = JobConfig {
    namespace: "billing".into(),
    instance_identity: instance_id,
    ..Default::default()
};
let sources = RedisJobSources::primary(client.clone())?;
let running = RedisJobPlan::new()
    .register(definition.clone(), handler)?
    .prepare_sources(sources, config)
    .await?
    .start()
    .await?;
let payload = JobPayload::new(
    br#"{"account":"42"}"#.to_vec(),
    JobWireCodec::Json,
    "wallet-sweep",
);
let outcome = running
    .control("primary")?
    .trigger(&definition, "settle-42", &payload)
    .await?;
```

Read `run_id` from `ManualFireOutcome::Fired` or `Adopted`. Check the definition and state on `NotFound` or `StateMismatch`. If your host already owns a `JobRepository`, call `confirm_layout` and `register(&definition, 0)`. Only proceed to `manual_fire(&definition, "settle-42", &payload)` on `Registered` or `Adopted`. This entry point does not start an executor.

### Go

Import `fmt` and `nasa/nadis/job`. This function body returns `(string, error)` and uses a `ctx` with a bounded deadline. Supply a standalone or Cluster go-redis `client` with `ContextTimeoutEnabled` enabled, positive dial, read, write and pool timeouts, and `MaxRetries: -1`. For Cluster also set `MaxRedirects: -1` and `DisableRoutingPolicies: true`.

```go
sources, err := job.NewSources([]job.SourceConfig{
	{
		Qualifier:   "primary",
		Client:      client,
		MaxInFlight: 16,
	},
})
if err != nil {
	return "", err
}
source, err := sources.Source("primary")
if err != nil {
	return "", err
}
layout, err := source.NewLayout(job.LayoutConfig{
	Namespace:         "billing",
	ShardCount:        64,
	FanoutBucketCount: 32,
	ProtocolVersion:   1,
	DispatchGroup:     "redis-job-executor",
	PubSubMode:        job.PubSubSharded,
})
if err != nil {
	return "", err
}
profile, err := layout.NewRuntimeProfile(job.DefaultRuntimeConfig())
if err != nil {
	return "", err
}
if err := profile.Confirm(ctx); err != nil {
	return "", err
}
space, err := layout.Keyspace()
if err != nil {
	return "", err
}
cfg := job.DefaultDefinitionConfig("wallet-sweep")
cfg.WorkerName = "wallet-sweep"
cfg.SchemaID = "wallet-sweep"
definition, err := space.NewDefinition(cfg)
if err != nil {
	return "", err
}
reg, err := layout.Register(ctx, definition, 0)
if err != nil {
	return "", err
}
if reg.Code != job.RegistrationCreated && reg.Code != job.RegistrationAdopted {
	return "", fmt.Errorf("registration rejected (%v)", reg.Code)
}
payload, err := job.NewPayload(job.PayloadConfig{
	SchemaID: "wallet-sweep",
	Codec:    job.WireCodecJSON,
	Bytes:    []byte(`{"account":"42"}`),
	MaxBytes: job.MaxPayloadBytes,
})
if err != nil {
	return "", err
}
out, err := profile.ManualFire(ctx, definition, "settle-42", payload)
if err != nil {
	return "", err
}
if out.Code != job.ManualFireCreated && out.Code != job.ManualFireAdopted {
	return "", fmt.Errorf("trigger rejected (%v)", out.Code)
}
return out.RunID, nil
```

An executor should also call `profile.ProbeCapabilities(ctx)`, bind its handlers, create the appropriate `RuntimeNode` and call `Run`. At shutdown call `StopAdmission`, then `Wait` before closing dependencies. The submission code alone does not start a consumer.

## Follow a Run across clients

Save the source, namespace, job name and returned Run ID together. For example, submit `settle-42` from Java, read it in Rust and let a compatible Go worker execute it. A retry with the original request ID can recover the Run ID after a lost reply while the deduplication record exists.

| Client | Read the same Run on `primary` in `billing` |
| --- | --- |
| Java | On a live scheduler, call `scheduler.findRun("wallet-sweep", runId)` and check the `Optional`. |
| Rust | Call `running.query("primary")?.run("wallet-sweep", &run_id).await?`. With Application, obtain the query handle from `app.redis_job_query("primary")?`. |
| Go | Use `space.ScheduleShard("wallet-sweep")`, then `layout.ReadRun(ctx, shard, runID)` on the original layout. Check both errors and use a live context with at most 30 seconds remaining. |

A missing record can indicate a different source, a different layout or expired history. Check the original business record before submitting again. Reading the owner or token grants no execution rights. When a worker stops renewing, recovery waits for lease expiry and a new claim. Fence downstream writes and deduplicate the business action across attempts.

## Multiple Redis sources

A source ID is part of the job identity. Map `primary` and `archive` consistently in every process. They can point to the same Redis instance or to separate deployments. Identical job names and request IDs create separate runs in each source even in the same namespace. Keep the original source ID on every retry.

Shared source IDs preserve case, hyphens, underscores and dots. Each pair, `east-1` and `east1`, or `orders` and `Orders`, denotes two distinct sources.
The raw input is limited to 1,024 bytes. Only ordinary ASCII spaces may surround the ID. The canonical ID has 1 to 128 ASCII characters, starts with a letter or digit and may also contain `.`, `_` and `-`.

Use `primary` for the default source. Case variants of `primary`, all names ending in `RedisProxy` regardless of suffix case, and lowercase `default` are reserved.
The Java scheduler accepts local aliases such as `PRIMARY` and `redisProxy` for `primary`, or `ledgerRedisProxy` for `ledger`. Rust maps `default` to `primary` only at the `RedisJobSources::insert` and `register` resource boundary.
Go and Rust reject reserved aliases as shared IDs. If existing jobs use a reserved name, stop new scheduling for that source, drain outstanding work and reconcile the stored data before switching all clients to a distinct ID. Renaming a source does not migrate Redis keys.

Java resolves each field for each source in priority order, preserving child order in nested Spring property sources. The registered ID takes priority over aliases within a layer. For example, `nasa.redis.job.sources.east-1.enabled=false` disables only `east-1` when `east1` is also registered. To disable the default source, use `nasa.redis.job.sources.primary.enabled=false` or the environment variable `NASA_REDIS_JOB_SOURCES_PRIMARY_ENABLED=false`. Java ignores `PRIMARY` in ordinary property keys.

Use identical IDs and namespaces in all three clients, preserving case, underscores and dots. For example, `nasa.redis.job.sources.north_1.namespace=finance` corresponds to `north_1` and `finance` in Go and Rust. A lookup-only property source can provide different namespaces for `orders` and `Orders`. If that layer returns only one value or the same value for both IDs, Java cannot establish ownership. Use a properties file that lists both original keys in that case.

With both `east.1` and `east_1` registered, `NASA_REDIS_JOB_SOURCES_EAST_1_NAMESPACE` is ambiguous. If a higher layer sets both `nasa.redis.job.sources[east.1].namespace` and `nasa.redis.job.sources[east_1].namespace`, each source uses its own setting. If only the first is covered, the ambiguous lower value blocks only the second. Namespace settings leave `NASA_REDIS_JOB_SOURCES_EAST_1_ENABLED` independent. Remove ambiguous variables and configure each source explicitly in a properties file.

For example, to set the executor capacity of `ledger` to 17 in Java, use `nasa.redis.job.sources.ledger.executor-capacity=17` or `NASA_REDIS_JOB_SOURCES_LEDGER_EXECUTOR_CAPACITY=17`. In Go, set `ExecutorCapacity` in that source’s `RuntimeConfig`. In Rust, override `executor_capacity` for that source in `JobConfig.sources`. Each executor registers its capacity per source. Other sources keep their own settings. Handler capacity must stay within the corresponding executor capacity.

| Client | Binding and invocation |
| --- | --- |
| Java | Register both `RedisProxy` instances. Enable `@EnableRedisJob` and `nasa.redis.job.enabled=true`. Annotate separate methods with `@RedisJob(qualifier = "primary", name = "billing")` and `@RedisJob(qualifier = "archive", name = "billing")`. Call `RedisJobSchedulers.scheduler("archive").triggerJson("billing", requestId, payload)`. Set a namespace override with `nasa.redis.job.sources.archive.namespace`. |
| Rust | Match each `RedisConfig.qualifier` to its source. Use `RedisJobSources::new().insert("primary", primary)?.insert("archive", archive)?`. Register definitions with `.qualifier("primary")` and `.qualifier("archive")` on the same plan and call `prepare_sources` and `start`. Use `running.control("archive")?` to trigger and `running.query("archive")?` to inspect the run. |
| Go | Pass two `job.SourceConfig` values with matching `Qualifier` and `Client` to `job.NewSources`. Resolve `sources.Source("primary")` and `sources.Source("archive")`. Check errors and create separate layouts, definitions, profiles and nodes. Use the archive profile and definition in `profile.ManualFire(ctx, definition, requestID, payload)`. |

Use the same Rust `qualifier` for the definition, keyspace and client. When combining the run repository, Fanout repository and executor registry, match the namespace, shard count and bucket count too. Mismatched bindings return `JobError::SourceMismatch`. Batch triggers check every item before sending the batch. Local registration on a low-level scanner or monitor returns no status. Rebuild it after registering a definition from a different source, as the next scan or reconciliation will be rejected. Verify that the configured Redis addresses lead to the intended data in every client.

Align layout and runtime settings separately for each source. Use the canonical ID `archive` across clients. Java bean aliases are local to Java. Stop submission on a missing, disabled or mismatched source. Never fall back to another source. Pause, drain, heartbeats, leases, shard completion and monitoring are scoped by source. Sources sharing one Redis instance share its availability risks.

## Schedule the same job in all three clients

Choose one schedule for the manual example and keep the name, worker, schema, schedule and definition revision in sync. Increase the revision on all clients when changing an existing definition. Different contents at the same revision put the job in conflict.

| Schedule | Java builder | Rust builder | Go `DefinitionConfig` |
| --- | --- | --- | --- |
| Every minute on the minute in UTC | `.cron("0 * * * * *", ZoneId.of("UTC"))` | `.cron("0 * * * * *", "UTC")?` | Set `Cron` to `"0 * * * * *"` and `Zone` to `"UTC"` |
| Fixed rate of one minute | `.fixedRate(Duration.ofMinutes(1))` | `.fixed_rate_ms(60_000)` | Set `FixedRateMillis` to `60_000` |
| One minute after completion | `.fixedDelay(Duration.ofMinutes(1))` | `.fixed_delay_ms(60_000)` | Set `FixedDelayMillis` to `60_000` |

Java uses `ZoneId` and `Duration` from `java.time`. Replace `.manual()` in Rust with the selected builder call. In Go, pass the result of `definition.NextFireAt(redisNowMillis)` as the third argument of `layout.Register`. Java and Rust calculate the first fire time during registration. Start each executor and let the scheduler fire the job. The handler must accept scheduled runs without a manual payload.

A fixed rate follows logical time. A fixed delay starts at terminal completion using Redis time. A `MISFIRE` run also restores the next fixed delay for the same enabled revision. A pending retry, a manual run, a paused definition or an older revision cannot replace that schedule.

Shared atomic operations use identical Lua resources. The client supplies the keys, arguments and reply format. Some operations support both a base call and an extended call that also checks execution identity and stored snapshots. Use the client API and preserve its validation arguments.

Redis time determines the lease deadline. A matching owner and token cannot extend a lease once that deadline has been reached. The deadline must match the expiry index. In the basic Rust and Java protocols, `STALE_OWNER` signals lost authority and `STATE_MISMATCH` covers a missing or inconsistent index. Inspect each result in a renewal batch. Go's extended renewal checks the execution contract as well and uses `LEASE_EXPIRED` for expiry. Stop external writes on lost authority and wait for recovery to acquire a new token.

The visibility index drives retries and serial handoffs. Go's `OrdinaryNode` and `RuntimeNode` recheck the relevant shard early after confirmed completion hints. Hosts calling `FinishRun` independently still schedule their own scans. When an executor disappears, a successor must wait for Redis to confirm lease expiry and take a higher attempt token. Downstream services should reject stale tokens and deduplicate by a stable business key.

## Fanout boundaries

The clients freeze compatible executors in a snapshot and direct shards to selected executors. Declare the target as `FANOUT_ONLY` and align its Worker, schema, codec and contract revision. Notifications wake executors. Durable acceptance, claiming and completion are distinct steps. Stop external writes when a lease or token is lost. Deduplicate redelivery using the stable `executionKey`.

| Client | Submit shards from an authorized root handler |
| --- | --- |
| Java | Start with `context.fanout(worker)`, call `partition(items, RedisJobPartitioners.balanced())`, then `dispatch()` |
| Rust | Build with `context.fanout(worker)?`, supply `shards(payloads)` matching the snapshot, then call `dispatch().await?` |
| Go | Call `Execution.PrepareFanoutRoot`, then `BeginFanout`, `AddFanoutShards`, `CommitFanout` and `MarkFanoutRootWaiting` on `RuntimeProfile`. Check each outcome. |

Go can claim a shard from a Rust or Java batch after checking the commit event, frozen snapshot, published shards, current inbox entry, target registration and waiting parent run. A native first delivery can start on receipt. A repeated wakeup cannot shorten a business retry delay. Leave `deliveryRootProof` absent on native batches. Go-created batches still require that proof and its digest. Stop admission on a missing first-delivery message, an incomplete commit or contradictory evidence. Use the stable `executionKey` to identify each shard across clients.

Within a shared source and namespace, use one compatible coordinator implementation for cancellation and cleanup. Clients differ in cancellation checks, cleanup cursors and payload reclamation. Keep Go's `CLEANING` and `CLEANED` workflow separate from Java or Rust coordinators for the same batch. Before switching, stop the old coordinators and inspect pending batches and cleanup progress. Use another namespace when necessary. RedisJob scripts can differ in scope and parameters. Do not swap them across clients.

## Share nonce receipts

Each example operates on the same Hash and ZSET. Begin with unused keys and separate nonces for the two operations. The first client obtains the initial values. Either of the other two clients can replay them.

1. Use the Java-compatible profile, `LegacyV1` in Rust and `NonceLegacyV1` in Go. `RustV2` pairs only Go and Rust. Set the Rust and Go layout marker IDs to the canonical value from Java's `RedisProxy.getQualifier()`. The default source `primary` maps to `redisProxy`, and `orders` maps to `ordersRedisProxy`. Keep the RedisJob source set to `primary`.
2. Use prefix `rpidem`, a seven-day window, one-day buckets and 256 ledger shards. Choose the same effective layout on all clients. Field expiry requires `HPEXPIRE` on every primary. Otherwise use time buckets throughout. Check the resolved layout even in automatic mode. Whole-bucket expiry can retain receipts beyond the requested window. Resolve layout conflicts at the existing marker instead of bypassing it with a new name.
3. Match the UTF-8 bytes of keys, Hash fields and ZSET members. Java can use `StringRedisSerializer` for keys, hash keys and values. Empty and entirely Unicode-whitespace nonces are rejected. Whitespace around a valid identifier participates in its identity.

### Java counters

Pass the delta before the nonce to `RedisProxy`. The Spring configuration prefix is `nasa.redis-proxy.idempotent-counter`.

```java
long value = proxy.hDecrByIdempotent("wallet:{42}", "available", 0L, "order-42");
double score = proxy.zIncrByIdempotent("rank:{42}", "alice", -1e-25, "rank-42");
```

### Rust counters

In `RedisConfig::new` the second argument is the client namespace. The source defaults to `primary`. Set `cfg.qualifier` explicitly before connecting for any named source and use its own layout marker.

Enable `redis` and configure the ledger before connecting to the Redis `url`. Reuse this client across calls.

```rust
use nasa::redis::{idempotent, CompatibilityProfile, RedisClient, RedisConfig};

let mut cfg = RedisConfig::new(url, "primary", CompatibilityProfile::LegacyV1);
cfg.idempotent_counter = Some(idempotent::IdempotentCounterCfg {
    layout_marker_id: "redisProxy".into(),
    ..Default::default()
});
let client = RedisClient::connect(cfg).await?;
let value = client
    .h_decr_by_idempotent("wallet:{42}", "available", 0, "order-42")
    .await?;
let score = client
    .z_incr_by_idempotent("rank:{42}", "alice", -1e-25, "rank-42")
    .await?;
```

### Go counters

Import `fmt` and `nasa/nadis`. Prepare the counter once and reuse it. This method body returns `error`. Go takes the nonce before the delta.

```go
cfg := nadis.DefaultNonceCounterConfig()
cfg.Profile = nadis.NonceLegacyV1
cfg.LayoutMarkerID = "redisProxy"
counter, err := nadis.PrepareNonceCounter(ctx, client, cfg)
if err != nil {
	return err
}
balance, err := counter.HDecrBy(ctx, "wallet:{42}", "available", "order-42", 0)
if err != nil {
	return err
}
score, err := counter.ZIncrBy(ctx, "rank:{42}", "alice", "rank-42", -1e-25)
if err != nil {
	return err
}
fmt.Println(balance.Code, balance.Value, score.Code, score.Value)
return nil
```

| Operation | Java | Rust | Go |
| --- | --- | --- | --- |
| String | `incrementIdempotent` / `decrementIdempotent` | `incr_by_idempotent` / `decr_by_idempotent` | `IncrBy` / `DecrBy` |
| Hash | `hIncrByIdempotent` / `hDecrByIdempotent` | `h_incr_by_idempotent` / `h_decr_by_idempotent` | `HIncrBy` / `HDecrBy` |
| ZSET | `zIncrByIdempotent` | `z_incr_by_idempotent` | `ZIncrBy` |

### Results, permissions and retries

- A first Hash decrement by zero creates a receipt. It initializes a missing field to `0` and preserves any existing integer. If the first result was `0`, adding `9` under a different nonce leaves a balance of `9`. Replaying `order-42` still returns `0`. Direction and delta do not participate in deduplication. Use a new nonce for a new operation.
- The first score in the example is `-1e-25`. All three clients use identical Lua for each counter layout. In addition to write and ledger permissions, grant `ZSCORE` for ZSET operations. A numeric zero from the backend also requires `ZRANK` and `ZCOUNT` to distinguish zero from a tiny score. Missing read permissions can cause rejection before a write.
- `DUPLICATE` returns the first receipt. `APPLIED_TTL_MISSING` means the mutation took effect. Check expiry settings and permissions. On timeout or an uncertain pipeline response, reconcile using the same nonce. Submissions can take effect again after receipt expiry or deletion. Reconcile discrepancies against the business ledger. A current score cannot reconstruct an old receipt.

See the component guides for [Java](https://github.com/nasa-runtime/nasa-redis/blob/main/README.en.md) · [Rust](https://github.com/nasa-runtime/nasa-runtime-rust/blob/master/README.en.md) · [Go](https://github.com/nasa-runtime/nasa-runtime-go/blob/master/README.en.md).
