# Architecture

[中文](architecture.md) | [English](architecture.en.md)

`nasa-runtime-rust` manages Rust server application lifecycles and combines durable transactions,
messaging and ordered execution for recoverable business workflows. Applications select capabilities
through `nasa`. Application owns resources and tasks; databases and message systems own durable facts.
An in-process state change is never sufficient evidence of a cross-system commit.

## Long connections and retained data

napp's startup permission covers naws listeners and connection tasks. A custom `protocol_handler` owns the raw
protocol while authentication keeps the accept-time deadline and tracked children keep their draining obligations.
Dynamic ProtocolBytes plans bound schemas and data; the last shared body owner releases receive capacity.
Applications implement routing, subscriptions and message authorization. Cancelling a waiter does not undo
external effects. Metric catalogs reserve capacity before Ready, and resource samples describe visibility rather
than business permission. See [protocol hosting](protocol-hosting.en.md).

## Capability layers

| Layer | Responsibility | Main crates |
| --- | --- | --- |
| Application facade | Features, public modules and macro entry points | `nasa` |
| Application lifecycle | Configuration, named resources, initialization, admission, supervision and shutdown | `napp`, `napp-macro` |
| Durable business operations | Local transactions, Inbox/Outbox, idempotency, Saga and audit | `natx-*`, `nainbox-*`, `naoutbox-*`, `nasaga-*` |
| Messaging and execution | Broker interaction, consumption ownership, local scheduling and capacity | `nadis`, `nafka`, `napart` |
| Protocols and supporting capabilities | HTTP, gRPC, configuration, discovery, secrets and observability | `naweb`, `nagrpc`, `naml` and others |

Components also support explicit assembly. Outside Application, the caller owns startup gates,
health supervision and resource release order. Application builds on Tokio; this project does not
implement another async executor or replace a database or message broker.

## Lifecycle and traffic admission

```text
features + component declarations + local/remote configuration
                            |
           final YAML validation and named resource probes
                            |
           Service startup hook registers business plans
                            |
           Prepare: migration gates and resource assembly
                            |
           initializers: before -> initialize -> after
                            |
           Seal, Ready assembly and task factory construction
                            |
           static checks, critical health and deadline revalidation
                            |
           commit Ready and activation under local state protection
                            |
           managed entry points run; discovery confirmation enables readiness
```

The diagram shows the principal business sequence; individual components can prepare internal
resources in different phases. Initializer dependency edges take precedence over numeric `order`.
All three initializer barriers complete before managed business entry points are activated. Failure
prevents readiness and cleans up acquired resources in reverse activation order. Cleanup cannot undo
external commits; initializers must use transactions or stable idempotency keys where needed.

A bound port proves only ownership of a listening resource. A gRPC listener in `Bound` does not
process RPCs. Discovery registration occurs after shared activation, and dynamic readiness remains
unavailable until registration is confirmed. Readiness depends on locally observed health evidence;
it cannot exclude remote failures that have not yet been observed.

Ordinary `spawn_background` and `spawn_critical` calls in the startup hook do not implicitly wait for
Ready. Use `serve_when_ready` for an application-owned listener. Initializer task factories construct
futures; they must not independently spawn tasks or open listeners.

Batch mode prepares resources and static initializers before the workload, activates selected outbound
resources, and cleans up after the workload. It does not publish Service readiness or accept consumer
and callback plans that require a long-running service.

## Named registries and dynamic calls

One `nadisc-runtime` owner manages named connections, explicit registration plans, shared observations
and shutdown in two stages. Standalone hosts and napp use the same implementation. Each connection
isolates credentials, scope, evidence and failures; each registration declares its reachable address
and mapped port. Nacos, Consul, Kubernetes and Static/DNS retain their own health contracts.
Kubernetes discovery is read-only and does not create Pods or Services.

`qualifier` selects a connection; `service` selects an alias within it. The default connection is
`primary`, with no implicit selection by map order or connection count. REST Mapping methods
override a trait qualifier. A complete `url` uses the default HTTP client without registry lookup
and cannot carry a qualifier. These routes share transport ownership while retaining different
target resolution. See the [configuration guide](discovery.md).

REST and gRPC revalidate the current instance, complete snapshot, permission and evidence deadline
at submission. A complete empty snapshot withdraws old candidates. Network failures permit ordinary
calls to retain facts only within bounded evidence validity; strict calls require current evidence.
Unknown registration outcomes retain unresolved responsibility. Administrative disablement or
deletion does not trigger registration again when local eligibility recovers.

Independent eligibility probes exclude their own registration result to avoid a health-check cycle.
Saga may use a separate recovery registration for capability renewal and committed results while
business readiness is closed. Authentication, catalog trust and transaction gates still apply.
Shutdown withdraws registrations before application draining and closes outbound observation and
transport resources afterwards, under a shared deadline.

## SQLite and the shared SQL entry

MySQL, PostgreSQL and SQLite share napp's `"db"` component and datasource catalog. Each named source
selects its driver, while imports from the matching `nasa::mapper` module select the typed Mapper
implementation. SQL method attributes remain the same; YAML does not translate SQL dialects.

SQLite combines an explicit file owner, bounded leases, native permission checks, source-bound
transactions and controlled result delivery. Application validates the complete source table,
creates resources and executes explicit migration plans before initialization and business admission.
A usage handle does not own shutdown authority; an old client cannot adopt a replacement source.

Independent leases receive the shorter request/configuration deadline before admission. Waiting and
subsequent SQL consume that deadline; ambient transactions retain their own total deadline. Native
work and close keep capacity and file ownership until actual exit, even after cancellation. SQLite
supports local transactions, consistent backup and restore to a new destination, without Saga,
Inbox/Outbox adapters or cross-source atomic commit. See the [SQLite guide](sqlite.md) (Chinese).

## Transactions, messages and Saga

```text
one local datasource transaction: Inbox claim + business writes + Outbox intent
                                                   |
                                                 COMMIT
                                                   |
                                  durable dispatcher delivery and retries
                                                   |
                                  downstream Inbox + local business transaction
```

An atomic chain binds to one database driver and datasource. Connecting to multiple databases does
not create a cross-database transaction, and after-commit callbacks do not provide durable dual writes.
Outbox delivery can repeat; consumers need stable message identities and transactional Inbox handling
or an equivalent idempotency strategy.

A Saga Orchestrator commits its Inbox, instance CAS, journal, timers and command Outbox in one
transaction. A Participant commits its Inbox, gate, business facts and result Outbox in another local
transaction. Definition digests and identities are revalidated before claiming deduplication keys.
Uncertain external effects require resolution or operator intervention. An unknown database commit
outcome must not be converted into an ordinary retry.

Committed results use Catalog authority that is separate from command routing. The shared Catalog,
frozen definitions for in-flight instances and producer trust must remain valid. A missing command
route may permit only the original result to converge; it does not reopen starts, timer claims,
management operations or readiness. Each request freezes its evidence deadline, revocation identity,
security publication generation and contract digest. Authority is revalidated across asynchronous
polls, after the instance lock and before transaction handoff; loss rolls back the whole transaction
and preserves the event for retry. A security A→B→A cycle cannot revive old authority.

Fencing capabilities constrain timer claims, renewal and completion; a former owner cannot continue
with expired authority. A reliable client writes business facts and start intent in the transaction
selected by `saga.client.datasource_ref`, and its dispatcher scans that same source. An explicit
conflicting Outbox source prevents startup. An event ID returned inside a transaction proves neither
the outer commit nor remote workflow completion.

These contracts provide recoverable eventual consistency, not cross-service ACID, physical exactly-once
execution or business isolation between Sagas. The detailed [Saga guide](saga-production.md) is in Chinese.

## Ordered consumption and execution isolation

Redis leases, pending entries and fencing determine durable takeover authority. `napart` runners
determine local execution. These are separate responsibilities: a consumer owns its runner set and
does not reuse Application's named runners.

Different Redis sources always have separate execution domains. Within one source,
`partition.executor.scope` selects `source`, `group` or `stream`. Each domain receives a fixed,
non-borrowing share of the source budget. Startup rejects a budget that cannot cover the full topology.
Within one instance and plan, same-key ordering crosses those domains and includes handler execution,
acknowledgement and precise retry. An uncertain ACK is reconciled without rerunning a successful handler.

Cross-process same-key ordering requires producers to route the normalized business key to the same
physical Stream. Delivery remains at least once, so handlers must be idempotent. Domains share Tokio
and the Redis client; local scheduling isolation is not thread, connection or backend isolation.
A standalone `napart` runner provides local execution without message persistence. See the Chinese
[partition consumption reference](../nadis/docs/partition.md).

## Multi-source RedisJob scheduling and cross-language takeover

`nasa` exposes attributes and handles, `napp` freezes the plan and manages shutdown, and `nadis` implements Redis scheduling, leases and recovery. Java, Go and Rust can submit, execute and take over work. Each source selects a connection. The job namespace and shard layout determine where records live.

Several nodes may scan the same due job. Redis uses server time and definition state to decide when to fire, persist the Run and dispatch it to a Stream. A claim grants a lease and an attempt token. After expiry another executor can claim a new token. A stale attempt cannot commit completion. Check ownership before writing and have downstream systems fence stale tokens and deduplicate actions already sent.

Fanout freezes a snapshot of compatible executors. Notifications wake targets. Durable receipt, claim, execution and aggregation are separate steps. Mixed workers can process shards in a batch. Keep cancellation and cleanup under one compatible coordinator implementation per source and namespace. See [cross-language calls and failure boundaries](../nadis/docs/redis-interop.en.md).

## Kafka sources, confirmation and recovery

`nasa::kafka` separates named sources, producer lanes, consumption owners and durable tasks.
Application configures `kafka` or `kafkas` and returns source-bound business handles; standalone
callers own the proxy, readiness checks and shutdown order themselves.

Ordinary consumption follows poll, current-assignment responsibility, bounded handling, Ack or DLT
confirmation, then safe-prefix commit. Subscription groups can use several owners sharing group
capacity. Process, source, group, partition and key budgets retain responsibility until actual work
exits; timeout does not release a still-running call, and stale Ack cannot advance a new assignment.

Same-cluster transactions use dedicated resources and stable deployment identities to atomically
commit complete input offsets and approved outputs. Cancellation cannot turn an in-flight commit
into an abort. An unknown result protects the owner; recovery reuses the identity and broker commit
position. Ordinary lanes, database writes and other external effects are outside this atomic scope.

Finite replay, single-destination transfer and DLT replay share durable formats with Java `nasa-kafka`.
Matching resources, compatible plans and checkpoint authority remain prerequisites. Processing or
destination confirmation precedes checkpoint persistence and progress publication; an intervening
failure can cause duplicates. Current readiness, health, metrics and close reports expose these
distinct facts. See the [component architecture](../nafka/README.md#运行架构与确认时刻).

## Configuration, identity and observability

`naml` owns the YAML boundary. Configuration loaders and `naml::yaml` share bounded event parsing,
with separate contracts for configuration assembly and protocol documents. `nasa/yml` re-exports both.
`nadisc-kubernetes` reads kubeconfig through the document API; `nafana-controller` uses a loader for
effective application configuration and the document encoder for Prometheus configuration.

The document API does not access files or environment variables or execute imports. Original keys,
strings and value types remain independent of configuration paths and expressions. Callers fix input,
text, node and depth budgets; alias copying is charged and failures return no partial result.
Authentication clients, target files and Prometheus publication remain with their respective owners:
the authentication adapter validates materials, while the controller revalidates its authority, replaces
the file and requests reload. File publication and backend adoption are separate confirmations;
a reload failure does not automatically undo the file replacement.

Strict configuration is selected through a factory before preflight. Three owners have separate roles:
`naml` produces bounded candidates and provenance, `config-boot` supplies Nacos text matching the declared
plan, and `napp` owns material preparation, observation and runtime publication. Business expressions
are evaluated after merging the base file, profile, ordered imports and environment overlays; only
required bootstrap dependencies are evaluated before the first remote fetch. Each filename glob uses
natural order with later files overriding earlier ones; separate declarations keep their positions.

Source permissions are fixed at startup: environment snapshots, imports, patterns, connections and
provider trust roots cannot be expanded by a runtime candidate. Files within a fixed pattern can appear,
disappear or change. Source identities are revalidated around reading and publication. Memory-only
loading uses caller-supplied documents without opening imports. Nested defaults evaluate the selected
branch while preserving empty-environment hits and environment-name aliases.

Source observation, desired configuration and component application are separate states. Equal values
still reconcile source changes and can advance the `config_observation` revision without advancing the
business configuration version. Rejection preserves the current view and observation. Published views
can contain distinct `Applied`, `ApplyFailed` and `RestartRequired` component states; there is no
cross-component rollback transaction. See [naml](../naml/README.md) and the
[integration guidance](migration.en.md#select-strict-configuration-assembly).

Named resources bind to explicit sources. Unknown names or a driver mismatch do not fall back to a
default connection. Configuration candidates are prepared before publication; a rejected candidate
preserves the previous view. Reading new YAML does not prove resources adopted it. Inspect application
state as well; frozen fields report `RestartRequired` when changed.

Authentication supplies a verified identity. Authorization freezes the request's policy and generation;
a message body's claimed identity does not establish trust. Deployments must configure ACLs, TLS/mTLS,
secrets, capacity and tenant boundaries explicitly.

SQL observability separates method execution, database execution, connection waiting and stream
consumption. Parameter output is off by default; development output is bounded and redacted.
Threshold notifications call an application implementation through a bounded queue. Notification
failure does not affect SQL or transaction results, and the queue does not guarantee durable delivery.
Metric export is configured through `grafana.observability`. The framework does not establish production
capacity or infer the target platform's expected instances.

## Shutdown and failure boundaries

Service mode withdraws traffic and closes admission, closes supervised work and initializers, then
runs business shutdown tasks and releases business resources and earlier components. Batch runs
business shutdown tasks after supervised work, releases business resources, then cleans up static
initializers. Every object has one final shutdown owner; all cleanup shares an absolute deadline.

Direct Runner cancellation immediately revokes new resource borrows and global entry points, but does
not guarantee asynchronous cleanup. Supervised futures that remain alive can retain responsibility
for releasing their dependencies. Client handles already copied outside the managed borrowing boundary
are not revoked. `Stopping` does not mean cleanup completed, and an exit code does not replace the
business shutdown report.

Cross-crash guarantees require durable facts. SIGKILL, `panic=abort`, blocking code and tasks that do
not yield are outside asynchronous deadline guarantees. The detailed Chinese references cover
[deployment](deployment.md), [operations](operations.md) and [managed capabilities](managed-capabilities.md).
