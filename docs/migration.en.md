# Integration and upgrades

[中文](migration.md) | [English](migration.en.md)

This guide explains how an existing Rust application adopts the dependency and runtime contracts
of `nasa 2.0.8`. The steps depend on the capabilities in use. A version number alone cannot establish
API, schema, message or configuration compatibility. For a new application, start with the
[quickstart](quickstart.en.md).

## Establish dependency identity and features

Prefer selecting capabilities through the facade:

```toml
[dependencies]
nasa = { version = "2.0.8", default-features = false, features = ["application", "web"] }
```

`version = "2.0.8"` is a Cargo compatibility range; the application's `Cargo.lock` fixes the resolved
versions. Applications using `sqlx::FromRow` or `sqlx::migrate!` still declare the appropriate direct
dependency; the facade does not implicitly make external crate names available to application code.

Inspect the application's graph for mixed registry, Git and local identities of the same component:

```bash
cargo metadata --format-version 1
cargo tree -d
cargo check --all-targets --locked
```

Build the feature combinations the application actually supports. Unrelated duplicate third-party
versions are not necessarily a problem. Pay particular attention to transaction contexts, macro ABI,
protocol types and resource owners that must share one component identity. Avoid unrelated graph-wide
dependency changes when adopting a particular component.

## Transfer lifecycle ownership

| Existing application responsibility | With Application |
| --- | --- |
| Tokio entry point and signal loop | Use `#[nasa::application]` as the sole process entry point |
| Database, Redis or Kafka connections | Declare sources in final YAML and let the component own them |
| Listener or background consumption loop | Use managed entry points; activate owned listeners through `serve_when_ready` |
| Business resources needed at startup | Register plans in the startup hook; acquire prepared resources in initializers |
| Application-owned asynchronous cleanup | Register `register_graceful_shutdown` in the hook or transfer cleanup to a resource owner; avoid duplicate close operations |

Libraries that do not need Application can assemble components explicitly and own their admission,
observability and cleanup. Decide the single owner of each resource before changing integration.
Copied external client handles do not acquire the revocation guarantees of managed resource borrows.

## Check configuration and entry points

- A non-empty `APP_CONFIG_FILE` selects the required main file; unset or empty uses `zcf/application.yml`. Relative paths resolve against the process working directory.
- `application.mode` selects Service or Batch. Set `service` explicitly for a long-running background
  process without an inbound component.
- Use `database` for a single source or `datasources` for named sources; the roots are mutually
  exclusive. PostgreSQL requires `driver: postgresql`; SQLite requires `driver: sqlite` and `sqlite.path`.
- Datasource names, Redis qualifiers and Kafka client names are resource identities. Unknown explicit
  references prevent startup.
- A single Redis source has durable identity `primary`; `default` is a lookup alias and does not rename
  persistent keys.
- Use `/readyz` for traffic admission. A bound port or one prepared component is insufficient.
- Connection sources and other frozen fields require restart when changed. New configuration does
  not prove hot application completed.

The detailed [Application contract](../napp/README.md), currently in Chinese, defines fields, defaults
and admission conditions.

## Adopt SQLite and the shared page contract

Select `application,mapper-sqlite`, import the same SQL macros from `nasa::mapper::sqlite`, and use
`nasa::tx::sqlite` for transaction boundaries. Each datasource may choose a different driver; changing
YAML does not translate SQL or row types. Existing SQLite files must satisfy identity, private
permissions, journal mode, migration history and exclusive ownership requirements. Startup does not
convert file modes or move application data automatically.

`DatabaseDriver` includes `MySql`, `PostgreSql` and `Sqlite`; exhaustive matches must cover all variants.
`PageRequest` preserves its JSON and readable fields, while constructors, deserialization and updates
validate nonnegative offset and positive limit. Replace struct literals and field assignments with
constructors or `set_offset_limit`; failed updates preserve the old value. Validate external page
inputs against the application's explicit maximum size.

SQLite-only features avoid MySQL/PostgreSQL runtimes, but all SQLite users in one program must share
one compatible native library. Keep semantic migration filenames and explicit persistent IDs; do not
rewrite applied SQL to bypass checksum mismatches. See the [SQLite guide](sqlite.md) and
[page contract](../namapper-core/README.md#分页输入与更新) (Chinese).

## Join RedisJob work already running in Java or Go

- Match the Redis endpoint and database, exact source name, job namespace, protocol version, shard and Fanout bucket counts, dispatch group and notification mode. Use `primary` for the default source. Java bean aliases are local. Renaming a source leaves existing keys in place. On a layout conflict preserve the marker and stop new writes.
- Match worker, contract revision, schema, codec and schedule. Keep existing Run IDs and deduplication records. When switching Fanout coordinator implementations, stop the old one first and check unfinished batches and cleanup progress.
- For shared counters use `LegacyV1` and match the ledger marker and expiry layout. The Java marker for `primary` is `redisProxy`. See [the three-client guide](../nadis/docs/redis-interop.en.md).

## Migrate Kafka source and configuration

The current `nafka` and its `napp`/`nasa` entry points require consumers to migrate their source and recompile; the patch number does not imply drop-in source compatibility. Keep the previous lockfile until migration is complete.

- Full `ConsumerConfig` literals need `concurrency` and `group_concurrency`. Prefer explicit overrides with `..Default::default()` and review the remaining defaults. Other public producer and lane configuration structures also have additional fields.
- Exhaustive `NafkaError` matches and complete field patterns must account for new variants and fields. Keep definite failure, unknown outcome, authorization denial and incomplete shutdown distinct.
- Producer defaults are `acks=all`, `enable_idempotence=true`, at most 10000 queued messages and 65536 KiB. Review broker ISR, throughput and memory requirements before adopting them.
- Managed Admin writes require explicit `container.admin_write` permission and broker ACL. The default managed view is read-only.
- Use `inspect_legacy_config` to review old configuration and decisions. Unknown fields and unsupported native overrides are rejected under the current contract.

Group offsets, transaction identities and checkpoints are not migrated automatically. Successful startup does not establish compatibility with an existing durable task plan.

## Preserve Kafka identity and delivery contracts

Ordinary and transaction groups share an exact-name domain: 1–1024 UTF-8 bytes, no NUL, not entirely
within the documented whitespace set, and no U+0000–0020 at either edge. Valid names are never trimmed
or normalized. An omitted macro group selects the default; an explicit empty group is invalid.
Existing groups outside the domain require a compatible client or an explicit migration, not automatic
renaming or copied committed offsets.

`nasa::kafka::inspect_legacy_config` returns a candidate and decisions without changing configuration
or broker state. Recheck source identity, delivery reliability, consumer concurrency, budgets, failure
policies, Admin permissions and readiness. Changing a group, broadcast identity or transaction
deployment identity can change durable responsibility.

Java/Rust interoperability preserves event names, keys, tombstones, ordered headers and codecs.
Task recovery additionally requires matching physical resources, compatible plans and checkpoints.
Kafka transactions cover complete input offsets and approved outputs in one cluster; ordinary lanes
and database writes do not join implicitly. See the [shared contract](../nafka/README.md#java-与-rust-的共同合同).

## Adopt multiple registries

The single-Nacos `nacos-discovery` component and `rest_discovery` root remain available. For named
connections, enable the required `discovery-nacos`, `discovery-consul` or `discovery-kubernetes`
features, declare `discovery`, remove the old root and configure `discovery.connections`. Both roots
are rejected together even when one is disabled. The managed Nacos HTTP adapter requires Nacos 3;
the compatibility SDK's server support does not establish HTTP adapter compatibility.

- Name the default connection lowercase `primary`; use `qualifier` for other exact names.
- Registrations and Saga targets use `qualifier`. The `connection_ref` alias cannot appear alongside it.
- Legacy `default_connection` remains an explicit override ahead of `primary`; new configuration needs no such field.
- Inject Mapping clients with `Client::with_clients(app.discovery()?.rest_clients()?)`; method qualifiers
  override the trait. `Client::new(selected_client)` supports methods without qualifiers only.
- Internet APIs use a complete `url` without a declared or inherited qualifier. Dynamic addresses use the request builder.
- Declare each registration's reachable IP and mapped port. Adding a connection does not register the application.

Connection configuration is frozen for the owner lifecycle. napp rejects an entire reload candidate
that changes `discovery`; restart to apply it. See the [configuration and API examples](discovery.md) (Chinese).


## Select strict configuration assembly

`YmlLoader` retains its base-file, profile, overlay and environment scope; it does not execute
`yml.imports`. Choose `nasa::yml::strict::ConfigLoader` explicitly for ordered filename imports and
provenance. With Application, use `#[nasa::application(..., config = configuration)]`; the factory
returns the strict loader before preflight. Source policies cannot be supplied later in the business
hook. See the [facade entry](../nasa/README.en.md#strict-configuration-assembly).

| Check | Application responsibility |
| --- | --- |
| Files and declarations | Set a boolean `optional` on strict map imports; establish base/profile paths, import directories and allowed roots; remove duplicate document keys and ambiguous literal keys |
| Merge order | Base → profile → ordered imports → environment overlays; the Nacos adapter places `nacos.imports` before `yml.imports` |
| Glob precedence | Natural full-filename order within each group: numeric runs `2`, `02`, `10`; later files override earlier ones without reordering separate groups |
| Types | Strict environment overlays, fallback and default text remain strings until `bind` or `ConfigSnapshot::deserialize/section`; native JSON consumers need document scalars or trusted `ValueHint::Scalar` |
| Default whitespace | Compatibility loading trims the default source text before evaluation; strict loading retains it; this trimming does not strip values obtained through references |
| Environment aliases | `${aa.bb.cc}`, `${aa-bb-cc}` and `${AA_BB_CC}` can still fall back to `AA_BB_CC`; exact tree and raw environment names win, including empty values |
| Nested defaults and literals | `${LOG_PATH:/usr/local/logs/${application.name}}` nests defaults; `$${name}` produces literal `${name}`; environment text is not recursively evaluated |
| Failure behavior | Invalid documents, syntax, path conflicts, missing required sources, changing sources and exceeded limits reject the candidate; preserving unresolved references does not accept malformed syntax |
| Runtime changes | Environment, profiles, imports, patterns, connections and trust roots require restart; adding or removing files inside a fixed pattern does not expand permissions |

Memory-only `load_documents` does not execute imports. A terminable reader process can supply documents
when hard read deadlines are needed; the host still validates and publishes the result. Strict file
loading is not a sandbox against malicious filesystem races and cannot forcibly interrupt kernel waits.

For reloads, inspect source observation revisions, snapshot versions and component state separately.
`ApplyFailed` is not cleared by unrelated or equal-value reads; equal candidates can be deduplicated.
Restart to assemble resources again after their conditions recover. The detailed
[operations reference](operations.md#配置刷新) is in Chinese.

## Select the YAML document API

Application configuration uses `nasa::yml::YmlLoader` or an explicit strict loader. Protocol documents
use `nasa::yml::yaml::{from_slice, to_string}`; both are available through the `yml` feature. Components
use the corresponding `naml` API, so applications need no separate parser backend. Custom budgets use
`from_slice_with_limits`, `to_string_with_limits` and `Limits`. The neutral value type is `serde_json::Value`.

Inputs must be single UTF-8 documents with string keys. Remove duplicate keys, expand merge keys into
explicit fields and remove unknown tags. Ordinary anchors and aliases are available within budgets.
Integers must fit `i64`/`u64`; decimals must fit finite `f64`. Use explicit strings for business identifiers
that require their original spelling or exceed the numeric range. Encoding does not retain comments,
layout or anchor names.

Protocol documents retain dots, brackets and empty string keys literally and do not evaluate `${...}`
or imports. Strict configuration has its own key restrictions. The caller validates the complete
document against its protocol and checks permissions before file replacement or external reload.
See the [facade example](../nasa/README.en.md#external-yaml-documents) and the smaller limits and credential
rules for [Kubernetes authentication](../nadisc-kubernetes/README.md#kubeconfig-文档边界).

## Check durable state and retry semantics

Before changing a deployed binary, establish that its target configuration can read the existing
schema, retained messages, Saga definitions, identities and active business instances. The application
registers business SQL migrations explicitly. Changing a crate version is not authorization to alter
existing durable data automatically.

| Capability | Contract to preserve |
| --- | --- |
| Transactions, Inbox and Outbox | One driver and datasource throughout each atomic chain |
| Reliable Saga client | Business facts, start intent and dispatcher share a transaction domain |
| Saga recovery | Retain referenced definitions and digests; resolve uncertain outcomes instead of blindly retrying |
| Redis consumption | Preserve key routing, group identity and pending-entry responsibility; an uncertain ACK is not proof of non-execution |
| Inbox retention | Keep deduplication markers for at least the actual maximum redelivery horizon |
| Shutdown | Close new admission, wait for in-flight responsibility, then release dependencies |

Establish backup and recovery procedures for the target environment. A rollback must account for
data and protocol readability; replacing a binary alone cannot undo committed schema or business
writes. The detailed [Saga](saga-production.md) and [deployment](deployment.md) references are in Chinese.

## Compatibility information

Component READMEs, rustdoc and protocol files define the current APIs and capability boundaries.
When an integration changes a public API, configuration shape or durable semantics, maintain both
language versions of the guidance and explain the caller's responsibilities. Source history remains
in Git. This guide does not claim that every older version supports a direct upgrade; applications
using components independently must also review those components' assembly contracts.
