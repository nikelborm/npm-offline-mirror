# Plan: effect-npm-mirror — Greedy NPM Registry Mirror

## Context

Build a self-hosted NPM registry mirror for fully-offline use cases. Users point their package manager at this server and it serves packages locally. The system proactively crawls dependencies recursively so the full closure is available offline. Files are stored unpacked on btrfs (deduped via reflinks), compressed at application level with zstd, and tarballs are generated on-the-fly from unpacked files. Redis is used for concurrent tarball streaming and caching. Network connectivity is monitored reactively via `ip monitor route` to pause/resume the download scheduler without polling.

## Monorepo Layout

```
effect-npm-mirror/
├── packages/
│   ├── schemas/          # branded types, Effect Schemas (Avro codecs), tagged errors — no I/O
│   ├── api-contract/     # HttpApi definition for the admin API (depends: schemas)
│   ├── shared/           # DB schema (Drizzle), migrations, AppConfig — depends: schemas
│   ├── btrfs/            # BtrfsService: mount/unmount, reflink probe
│   ├── zstd/             # ZstdService: per-extension dict loading, compress/decompress
│   ├── storage/          # ContentStore, PackageStore, TarballGenerator (depends: btrfs, zstd, shared)
│   ├── redis/            # RedisCache service + Redis Streams tarball protocol + DistributedLock
│   ├── crawler/          # npm client, dep resolver, local-fs/git/github scanners, downloader
│   ├── scheduler/        # network monitor, job queue, download workflow, rate limiter
│   ├── registry-server/  # HTTP NPM proxy (HttpRouter)
│   ├── daemon/           # wires everything + AdminApi handlers + docker target
│   ├── daemon-cli/       # @effect/cli CLI — uses api-contract HttpApi client
│   ├── daemonless-cli/   # @effect/cli CLI that speaks directly to storage+DB
│   └── super/            # re-exports all four runtime bundles
├── package.json          # bun workspaces: ["packages/*"]
├── tsconfig.json         # project references to all packages
├── biome.json
└── docker/
    ├── Dockerfile        # FROM oven/bun:1.2-alpine; alpine + btrfs-progs + zstd + git + iproute2
    └── docker-compose.yml  # daemon + postgres:16-alpine + redis:7-alpine (maxmemory allkeys-lru)
```

## Package Dependency Graph (build order)

```
schemas
  └── api-contract  (depends: schemas)
  └── shared        (depends: schemas)
  └── btrfs         (depends: schemas)
  └── zstd          (depends: schemas)
  └── redis         (depends: schemas)             ← also houses DistributedLock (effect-distributed-lock, Redis backend)
  └── storage       (depends: schemas, shared, btrfs, zstd, redis)
  └── crawler       (depends: schemas, shared, storage)
  └── scheduler     (depends: schemas, shared, storage, crawler, redis)
  └── registry-server (depends: schemas, shared, storage, redis)
  └── daemon        (depends: all above, api-contract)
  └── daemon-cli    (depends: schemas, api-contract)
  └── daemonless-cli (depends: schemas, shared, storage, crawler)
  └── super         (depends: all above)
```

## Key Dependencies (package.json excerpts)

**Workspace root devDeps**: `@biomejs/biome`, `typescript`, `drizzle-kit`, `@types/bun`

**schemas**: `effect`, `@effect/platform`, `effect-schema-avro`, `avsc`

**api-contract**: `effect`, `@effect/platform` (+ workspace dep on `schemas`)

**shared**: `effect`, `@effect/platform`, `@effect/sql`, `@effect/sql-pg`, `@effect/sql-drizzle`, `drizzle-orm` (+ workspace dep on `schemas`)

**btrfs**: `effect`, `@effect/platform-bun` (+ workspace dep on `schemas`)

**zstd**: `effect`, `@effect/platform-bun`, `@mongodb-js/zstd` (+ workspace dep on `schemas`)

**storage**: `effect`, `@effect/platform-bun` (+ workspace deps on `schemas`, `shared`, `btrfs`, `zstd`, `redis`)

**redis**: `effect`, `@effect/platform-bun`, `ioredis`, `effect-distributed-lock` (+ workspace dep on `schemas`)

**crawler** adds: `@effect/platform-bun`

**scheduler** adds: `@effect/platform-bun`, `@effect/experimental`, `@effect/workflow` (+ workspace dep on `redis`)

**daemon** adds: all packages + `@effect/cluster` (for workflow engine)

**daemon-cli**: `@effect/cli` + workspace deps on `schemas`, `api-contract`

**daemonless-cli**: `@effect/cli` + workspace deps on `schemas`, `shared`, `storage`, `crawler`

## Database Schema (`packages/shared/src/db/schema.ts`)

```typescript
// Enums:
//   crawl_source_type: 'local_fs' | 'git_repo' | 'github_user' | 'github_org'
//   download_job_status: 'pending' | 'running' | 'done' | 'failed'
//   download_job_priority: 'high' | 'low'
//     high = reactive pull (package manager requested a specific version not yet cached)
//     low  = passive background crawl (dependency closure filling, non-required versions)

packages              // id, scope, name, full_name UNIQUE, latest_version
package_versions      // id, package_id FK, version, downloaded, download_path  (no manifest_json — stored as meta.avro)
file_hash_index       // id, hash UNIQUE (hex sha256), storage_path, size, compressed_size, dict_category VARCHAR(20)
crawl_sources         // id, type, path_or_url, last_crawled_at, config_json, enabled
git_repo_refs         // id, crawl_source_id FK, ref_name, last_commit_hash, last_checked_at
download_jobs         // id, package_name, version, priority (high|low), status, attempts, error_message, worker_id, locked_at, created_at
access_log            // id, package_name, version, client_ip, request_path, accessed_at
```

Migrations run via `SqlMigrator.run` wired into daemon startup Layer using `@effect/sql`.

## File Storage Layout (btrfs)

```
{STORAGE_PATH}/
├── content/{2-char-prefix}/{sha256}   # zstd-dict-compressed file content (content-addressed)
├── packages/{scope?}/{name}/{version}/
│   ├── files/{original-path}          # reflinks → content/{hash}
│   └── meta.avro                      # VersionManifest in Avro binary (effect-schema-avro)
└── registry/{scope?}/{name}/
    └── packument.avro                 # PackumentEnvelope in Avro binary (no per-version manifests)
```

Deduplication: files with identical content share one `content/{hash}` entry. Each package version's `files/` tree is full of reflinks pointing into the content store. On non-btrfs (folder mode), regular copies are used transparently.

The `dict_category` column in `file_hash_index` records which zstd dictionary was used to compress a given hash (needed for decompression). If two different file extensions happen to produce identical raw content (hash collision), the first-stored `dict_category` wins; correctness is preserved because the decompressor always uses the stored category.

## Service Layers Composition

### Infrastructure (bottom)
```typescript
const DbLayer = PgClient.layer(DbConfig)          // from DATABASE_URL env
const DrizzleLayer = PgDrizzle.layer.pipe(Layer.provide(DbLayer))
const BunCtxLayer = BunContext.layer               // FileSystem + CommandExecutor
```

### Storage stack
```typescript
// packages/btrfs
const BtrfsLayer = BtrfsService.layer(btrfsConfig).pipe(Layer.provide(BunCtxLayer))
// Layer.scoped: mount img (udisksctl) on acquire, unmount on release; probe reflink support

// packages/zstd
const ZstdLayer = ZstdService.layer.pipe(Layer.provide(BunCtxLayer))
// Layer.scoped: loads all dict files from assets/dicts/ into memory on startup

// packages/storage
const ContentLayer = ContentStore.layer.pipe(
  Layer.provide(Layer.mergeAll(BtrfsLayer, ZstdLayer, DrizzleLayer))
)
const PackageStoreLayer = PackageStore.layer.pipe(
  Layer.provide(Layer.mergeAll(ContentLayer, DrizzleLayer, BunCtxLayer))
)
const TarballGenLayer = TarballGenerator.layer.pipe(
  Layer.provide(Layer.mergeAll(PackageStoreLayer, BunCtxLayer))
)

// packages/redis
const RedisCacheLayer = RedisCache.layer(redisUrl)  // Layer.scoped wrapping ioredis
```

### Crawler stack
```typescript
const NpmClientLayer = NpmRegistry.layer.pipe(Layer.provide(BunCtxLayer))
const DownloaderLayer = PackageDownloader.layer.pipe(
  Layer.provide(Layer.mergeAll(PackageStoreLayer, NpmClientLayer))
)
const DepResolverLayer = DependencyResolver.layer.pipe(
  Layer.provide(Layer.mergeAll(NpmClientLayer, DrizzleLayer))
)
const GitScannerLayer   = GitRepoScanner.layer.pipe(Layer.provide(Layer.mergeAll(BunCtxLayer, DrizzleLayer)))
const GithubCrawlerLayer= GithubCrawler.layer.pipe(Layer.provide(Layer.mergeAll(NpmClientLayer, DrizzleLayer)))
const LocalScannerLayer = LocalFsScanner.layer.pipe(Layer.provide(Layer.mergeAll(BunCtxLayer, DrizzleLayer)))
```

### Scheduler stack
```typescript
const NetworkMonitorLayer = NetworkMonitor.layer.pipe(Layer.provide(BunCtxLayer))
// Effect.forkDaemon(Command.streamLines("ip monitor route")) → Ref<state> + PubSub

const JobQueueLayer = JobQueue.layer.pipe(Layer.provide(Layer.mergeAll(DrizzleLayer, NetworkMonitorLayer)))
// download_jobs table as persistent queue; online/offline gate via Deferred latch

const WorkflowEngineLayer = ClusterWorkflowEngine.layer.pipe(Layer.provide(DbLayer))
const DownloadWorkflowLayer = DownloadWorkflow.toLayer(...).pipe(
  Layer.provide(Layer.mergeAll(WorkflowEngineLayer, DownloaderLayer, DepResolverLayer, JobQueueLayer))
)

const SchedulerLayer = Scheduler.layer.pipe(
  Layer.provide(Layer.mergeAll(NetworkMonitorLayer, JobQueueLayer, DownloadWorkflowLayer))
)
```

### HTTP layers
```typescript
// NPM registry proxy: HttpRouter (needs raw response control for streaming tarballs)
const RegistryRouterLayer = RegistryRouter.layer.pipe(
  Layer.provide(Layer.mergeAll(PackageStoreLayer, TarballGenLayer, RedisCacheLayer, DrizzleLayer))
)
const RegistryServerLayer = HttpServer.serve(registryApp).pipe(
  Layer.provide(Layer.mergeAll(RegistryRouterLayer, BunHttpServer.layer({ port: registryPort })))
)

// Admin API: HttpApi (typed, for CLI interop)
const AdminApiLayer = HttpApiBuilder.api(AdminApi).pipe(
  Layer.provide(Layer.mergeAll(SchedulerLayer, DrizzleLayer, GithubCrawlerLayer))
)
const AdminServerLayer = HttpApiBuilder.serve().pipe(
  Layer.provide(Layer.mergeAll(AdminApiLayer, BunHttpServer.layer({ port: adminPort })))
)

// Master composition
export const DaemonLayer = Layer.mergeAll(
  RegistryServerLayer,
  AdminServerLayer,
  SchedulerLayer,
  // All transitive deps pulled in automatically by Layer.provide chains
)
```

## Critical Files to Create

### packages/schemas/src/
- `index.ts` — re-exports everything
- `types.ts` — branded types: `PackageName`, `SemVer`, `Sha256Hash`, `StoragePath`, `DictCategory`
- `packument.ts` — Effect Schemas: `PackumentEnvelope` (dist-tags, time, modified — no per-version manifests) and `VersionManifest` (one version's full manifest), both wrapped with `avro()` from `effect-schema-avro`; `NpmPackument` (assembled view for HTTP responses — plain Schema.Struct, not Avro-wrapped)
- `admin.ts` — `DaemonStatus`, `AddCrawlSourceRequest`, `CrawlSourceResponse`, `DownloadJobResponse`
- `Errors.ts` — tagged error hierarchy: `StorageError`, `PackageNotFoundError`, `DownloadError`, `CrawlError`, `RedisError`, `BtrfsError`, `ZstdError`, `DaemonNotFoundError`

### packages/api-contract/src/
- `index.ts` — re-exports
- `AdminApi.ts` — `HttpApi.make("admin")` definition with groups: `status` (GET `/admin/status → DaemonStatus`), `crawl-sources` (CRUD), `packages` (POST `/admin/packages`), `jobs` (GET `/admin/jobs`), `scheduler` (POST `/admin/scheduler/pause`, `/admin/scheduler/resume`)

### packages/shared/src/
- `index.ts` — re-exports
- `Config.ts` — `AppConfig = Config.all({...})` covering all env vars below
- `db/schema.ts` — Drizzle tables (listed above)
- `db/migrations/0001_initial.ts` — Effect SQL DDL migration
- `db/index.ts` — re-exports

> **Risk**: `effect-schema-avro` is active WIP. Pin an exact version; verify encode→decode roundtrips for both `PackumentEnvelope` and `VersionManifest` in unit tests on day one. If the library proves too unstable, fallback is to replace `avro(Schema)` with a plain `encode/decode` pair that uses `avsc` directly.

### packages/btrfs/src/
- `BtrfsService.ts` — `Context.Tag` + `Layer.scoped`; mount/unmount img via `udisksctl` (`CommandExecutor`); probe reflink via `copyFile(src, dst, COPYFILE_FICLONE_FORCE)`; exposes `storagePath`, `hasReflink`, `reflink(src, dst)`; falls back to plain copy if `ENOTSUP`
- `index.ts` — re-exports

### packages/zstd/assets/dicts/
Pre-trained binary dictionary files: `.js`, `.ts`, `.d.ts`, `.json`, `.map`, `.css`, `.html`, `.md`. Committed as binary blobs. Absent files → plain zstd fallback (no error at startup).

### packages/zstd/src/
- `ZstdService.ts` — `compress(buf, ext: string)→Effect<Uint8Array, ZstdError>`, `decompress(buf, dictCategory: DictCategory)→Effect<Uint8Array, ZstdError>`; `layer` scans `assets/dicts/` and loads all dict files into a `Map<DictCategory, Buffer>` at startup; `ext → dictCategory` normalises aliases (`.mjs→.js`, `.cjs→.js`, `.tsx→.ts`, `.htm→.html`, `.scss/.less→.css`, `.markdown→.md`); unknown extensions → `dictCategory = ''` → plain zstd; uses **native bindings** (`@mongodb-js/zstd`) — do NOT spawn `zstd` CLI subprocesses, which would be far too slow when compressing/decompressing thousands of files per tarball
- `internal/extMap.ts` — pure `extToDictCategory(ext: string): DictCategory` lookup table
- `index.ts` — re-exports

### packages/storage/src/
- `ContentStore.ts` — `put(data, hash, ext?: string)`, `has(hash)`, `get(hash)`, `link(hash, linkPath)`; `put` acquires `DistributedLock("content:{hash}")` before writing to prevent duplicate concurrent writes; write zstd-compressed bytes (via ZstdService, passing `ext`) to `content/{2char}/{hash}`; INSERT OR IGNORE into `file_hash_index` with `dict_category = extToDictCategory(ext)`; on `get` look up `dict_category` then decompress with the correct dict
- `PackageStore.ts` — `storeVersion(...)`, `hasVersion(...)`, `listFiles(...)`, `storePackumentEnvelope(...)`, `getVersionManifest(...)`, `assemblePackument(name)→NpmPackument`; packument operations encode/decode `PackumentEnvelope` and `VersionManifest` via their Avro codecs (`S.encode`/`S.decode` from effect-schema-avro); `assemblePackument` reads the envelope from `packument.avro` then collects all `meta.avro` files under `packages/{name}/*/meta.avro` to build the `versions` map for the HTTP response
- `TarballGenerator.ts` — files in `filesDir` are reflinks to `content/{hash}` and therefore zstd-compressed; cannot be tarred directly; for each file: read compressed bytes, look up `dict_category` from `file_hash_index`, decompress via `ZstdService`, write to a temp dir; then spawn `tar -cz -C {tmpDir} .` → `Stream<Uint8Array>`; clean up temp dir on stream finalizer
- `internal/hash.ts` — SHA256 via `Bun.CryptoHasher`; hash is always computed over the **raw uncompressed bytes** before compression so identical content from different file types (which may use different dicts) maps to the same hash and deduplicates correctly
- `internal/paths.ts` — pure functions: `contentPath`, `packageVersionDir`, `packageFilesDir`, `packumentPath`

### packages/redis/src/
- `RedisCache.ts` — `Context.Tag` + `Layer.scoped` wrapping `ioredis.Redis`; exposes `get(key)`, `set(key, value, ttlSeconds)`, `streamOrSubscribe(key, generate: Stream<Uint8Array>)→Stream<Uint8Array>`; the `streamOrSubscribe` method implements the tarball concurrency protocol: acquire `SET NX EX` lock → if acquired: run `generate`, append each chunk to stream via `XADD tarball:chunks:{key} * data base64(chunk)`, append sentinel `XADD tarball:chunks:{key} * data __END__`, then cache assembled bytes; if not acquired: read from stream via `XREAD BLOCK COUNT 100 STREAMS tarball:chunks:{key} 0-0`, consuming entries until the `__END__` sentinel or `__ERROR__:{msg}` entry; late joiners benefit from stream persistence since all entries remain until explicit `DEL` after caching; or fall back to direct cache hit via `GET tarball:data:{key}`
- `DistributedLock.ts` — `Context.Tag` with two `Layer` implementations: (1) `DistributedLock.redisLayer` — backed by `effect-distributed-lock` using the shared `ioredis` connection (Redis backend, Lua scripts); (2) `DistributedLock.localLayer` — backed by a plain `Effect.Semaphore` (in-process only, no Redis required); `daemonless-cli` and unit tests provide `localLayer`; `daemon` provides `redisLayer`; exposes `withLock(key, effect)` wrapping `withPermits(1)`; used by `ContentStore` (key `"content:{hash}"`) and `DownloadWorkflow` (key `"download:{name}@{version}"`) to prevent duplicate concurrent work
- `index.ts` — re-exports

### packages/crawler/src/
- `NpmRegistry.ts` — `fetchPackument(name)`, `fetchVersionManifest(name,ver)`, `fetchTarball(url)→Stream<Uint8Array>`; uses `BunHttpClient`; upstream URL from `AppConfig.npmRegistryUrl`
- `PackageDownloader.ts` — `downloadVersion(name, ver)`: fetch tarball stream → unpack via `tar` subprocess → iterate files → `ContentStore.put` + `PackageStore.storeVersion`
- `DependencyResolver.ts` — `resolveDeps(name, ver)→Array<{name,ver}>`: fetch packument → all versions → extract all dep names from `dependencies+devDependencies+peerDependencies` → look up in DB, return unknown ones; callers enqueue these as `priority: "low"` (passive background fill)
- `LocalFsScanner.ts` — walk with `FileSystem.readDirectory` recursively; parse `package.json` → emit `DiscoveredPackage`; skip `node_modules`
- `GitRepoScanner.ts` — `Command.make("git","for-each-ref",...)` → check `git_repo_refs` table → if new commit: `git checkout`, scan files; update DB
- `GithubCrawler.ts` — paginate GitHub API `/users/{u}/repos` and `/orgs/{o}/repos`; clone each repo as bare; delegate to `GitRepoScanner`; rate-limit via `Schedule.exponential`
- `internal/gitShell.ts` — thin wrappers: `gitClone`, `gitFetch`, `gitForEachRef`, `gitCheckout` using `Command` executor
- `internal/npmPackument.ts` — `Schema.decodeUnknown(NpmPackument)` helpers

### packages/scheduler/src/
- `NetworkMonitor.ts` — `Context.Tag`; `layer`: `Command.make("ip","route","show","default")` for initial probe; `Command.streamLines("ip monitor route")` in `Effect.forkDaemon`; parse lines for "default via" appearing/vanishing; `Ref<state>` + `PubSub` for broadcasting
- `JobQueue.ts` — `offer({name, ver, priority: "high" | "low"})`, `take(handler)`; backed by `download_jobs` table; maintains **two logical queues**: `high` (reactive — a package manager requested this specific version) and `low` (passive — background dependency-closure fill); `take` always drains `high` before `low` (SQL: `ORDER BY CASE priority WHEN 'high' THEN 0 ELSE 1 END, created_at`); deduplication at offer-time: INSERT with ON CONFLICT(package_name, version) DO UPDATE SET priority = CASE WHEN excluded.priority = 'high' OR priority = 'high' THEN 'high' ELSE 'low' END so a high-priority request will upgrade a pending low job (NOTE: do not use GREATEST on the enum — Postgres enum ordering is definition order, so GREATEST('high','low') returns 'low' if 'high' is defined first); poll-free online gate: `Deferred<never>` latch toggled by `NetworkMonitor` subscription
- `DownloadWorkflow.ts` — `Workflow.make({name: "PackageDownload", idempotencyKey: ({packageName, version}) => "${packageName}@${version}"})` + `toLayer(...)`; `@effect/cluster` ensures a workflow with a given idempotency key is never started twice — completion state is durably persisted and the second call returns immediately; workflow steps: (1) `DistributedLock("download:{name}@{version}")` guard to prevent concurrent execution of the same job across workers; (2) Activity: `PackageStore.hasVersion` → short-circuit if already done; (3) Activity: `PackageDownloader.downloadVersion`; (4) Activity: `DependencyResolver.resolveDeps` → `JobQueue.offer` each unknown dep with priority `"low"`
- `RateLimiter.ts` — per-domain rate limiter using `@effect/experimental` `RateLimiter`
- `Scheduler.ts` — `Effect.forkDaemon(Effect.forever(JobQueue.take(DownloadWorkflow.start)))` × `maxConcurrentDownloads`; high-priority slots: first `ceil(maxConcurrentDownloads * 0.75)` workers drain both queues (high first); remaining workers drain low only if no high jobs are pending; exposes `pause/resume` for admin API
- `internal/onlineGate.ts` — `Deferred`-based latch helper

### packages/registry-server/src/
- `RegistryApi.ts` — `HttpRouter` (not HttpApi): routes for `GET /:package`, `GET /@:scope/:package`, `GET /:package/:version`, `GET /:package/-/:tarball`, `PUT /:package`
- `RegistryHandlers.ts` — implement each route; rewrite tarball URLs in packument responses; serve from `PackageStore`, fall through to upstream when not cached; enqueue missing package@version as `priority: "high"` (reactive pull — a real package manager is waiting)
- `ProxyMiddleware.ts` — log to `access_log` table only; enqueueing is handled by `RegistryHandlers` after a cache-miss check, not here (middleware fires on every request including already-cached ones, so enqueueing here would be redundant and noisy)
- `TarballRoute.ts` — call `RedisCache.streamOrSubscribe(key, TarballGenerator.generate(...))`; set `Content-Type: application/octet-stream`

### packages/daemon/src/
- `index.ts` — `BunRuntime.runMain(Effect.never.pipe(Effect.provide(DaemonLayer)))`
- `DaemonLayer.ts` — master `Layer.mergeAll(...)` as described above
- `AdminHandlers.ts` — `HttpApiBuilder.group(AdminApi, "admin", handlers => ...)` implementing the contract from `api-contract`
- `SocketDiscovery.ts` — write `~/.npm-mirror/daemon.json` on startup (pid, ports, startedAt); delete on scope release

### packages/daemon-cli/src/
- `index.ts` — `@effect/cli` root command with `--host` option
- `Discover.ts` — read `~/.npm-mirror/daemon.json`; fallback: probe `localhost:4874/admin/status`
- `DaemonClient.ts` — `HttpApiClient.make(AdminApi)` (from `api-contract`) pointed at discovered admin URL via `BunHttpClient`
- `commands/status.ts`, `add.ts`, `sync.ts`, `config.ts`

### packages/daemonless-cli/src/
- `index.ts` — `@effect/cli` root command; provides all storage/crawler layers directly; provides `DistributedLock.localLayer` (in-process semaphore) so no Redis server is required
- `commands/import.ts` — ingest packages from filesystem path/git/github
- `commands/export.ts` — serve registry or export tarballs
- `commands/inspect.ts` — list stored packages, show stats
- `commands/migrate.ts` — run DB migrations

### packages/super/src/
- `index.ts` — import daemon entry + re-export both CLI commands; single binary supporting all modes via subcommand

## Environment Variables (AppConfig)

| Var                        | Default                      | Notes                                  |
| -------------------------- | ---------------------------- | -------------------------------------- |
| `DATABASE_URL`             | required                     | PostgreSQL connection string           |
| `REDIS_URL`                | `redis://localhost:6379`     |                                        |
| `REGISTRY_PORT`            | `4873`                       | NPM-compatible port                    |
| `ADMIN_PORT`               | `4874`                       | Admin API port                         |
| `STORAGE_PATH`             | `./storage`                  | Mount point or folder                  |
| `STORAGE_MODE`             | `folder`                     | `path` \| `img` \| `folder`            |
| `STORAGE_IMG_PATH`         | —                            | Required if mode=`img`                 |
| `GITHUB_TOKEN`             | —                            | Optional; raises rate limit to 5000/hr |
| `NPM_REGISTRY_URL`         | `https://registry.npmjs.org` | Upstream                               |
| `MAX_CONCURRENT_DOWNLOADS` | `4`                          | Download parallelism                   |
| `LOG_LEVEL`                | `Info`                       |                                        |

## btrfs Mode Details

### folder / path mode
- `storagePath` is used directly
- reflink probe: attempt `copyFile(a,b, COPYFILE_FICLONE_FORCE)`; if `ENOTSUP` → `hasReflink=false`, fall back to `copyFile(a,b)` silently
- **Caveat**: `COPYFILE_FICLONE_FORCE` (`fs.constants.COPYFILE_FICLONE_FORCE`) is a Linux ioctl-backed constant; it is available in Node.js v18+ but Bun compatibility should be verified at project start — if Bun does not expose it, call `BtrfsService.reflink` via a raw `cp --reflink=always` subprocess instead

### img mode (userland, no root)
- Acquire: `udisksctl loop-setup -f {imgPath} --no-user-interaction` → parse `/dev/loopN`; then `udisksctl mount -b /dev/loopN --no-user-interaction` → parse mount path
- Release: `udisksctl unmount -b /dev/loopN` + `udisksctl loop-delete -b /dev/loopN`
- Both commands run via `CommandExecutor` and output is parsed with regex

## Tarball Concurrent Serving Protocol (Redis)

```
Client 1 (first): SET tarball:lock:{key} {uuid} NX EX 300
  → acquired → spawn TarballGenerator.generate stream
  → each chunk: XADD tarball:chunks:{key} * data base64(chunk)
  → done:       XADD tarball:chunks:{key} * data __END__
  → SET tarball:data:{key} {assembledBytes} EX 3600
  → DEL tarball:chunks:{key}

Client 2 (concurrent): fails lock
  → XREAD BLOCK 0 COUNT 100 STREAMS tarball:chunks:{key} 0-0
  → consume entries until data == "__END__" or data starts with "__ERROR__:"
  → stream persists in Redis until Client 1 issues DEL after caching,
     so late joiners replay all already-written entries then block for the rest

Client 3 (after cache): GET tarball:data:{key} → direct cache hit
```

## Incremental Crawling

- **Local dirs**: tracked by `crawl_sources.last_crawled_at`; re-scan directories on next crawl trigger
- **Git repos**: `git_repo_refs` stores last seen commit hash per ref; skip unchanged refs
- **GitHub users/orgs**: `crawl_sources.last_crawled_at`; new repos discovered by comparing full list; existing repos delegated to GitRepoScanner

## zstd Dictionary Strategy

Per-extension dictionaries live under `packages/storage/assets/dicts/` with filenames matching the target extension (e.g. `.js`, `.ts`, `.d.ts`, `.json`, `.map`, `.css`, `.html`, `.md`). All files in the directory are loaded into memory at daemon startup via `ZstdService.layer`.

**Extension → dict category mapping** (normalised in ZstdService, not stored in the DB):
| Extensions               | Dict file            |
| ------------------------ | -------------------- |
| `.js`, `.mjs`, `.cjs`    | `dicts/.js`          |
| `.ts`, `.tsx`            | `dicts/.ts`          |
| `.d.ts`                  | `dicts/.d.ts`        |
| `.json`                  | `dicts/.json`        |
| `.map`                   | `dicts/.map`         |
| `.css`, `.scss`, `.less` | `dicts/.css`         |
| `.html`, `.htm`          | `dicts/.html`        |
| `.md`, `.markdown`       | `dicts/.md`          |
| everything else          | no dict (plain zstd) |

**Workflow**:
1. **Initial**: ship pre-trained per-extension dictionaries (built from a full NPM mirror sample) as binary assets in `packages/storage/assets/dicts/`. Absent dict files → silent fallback to plain zstd for that extension.
2. **Rebuild**: admin CLI command `npm-mirror build-dict --ext .js` trains a new dictionary from matching content in the local store using `zstd --train` (subprocess); replaces the asset file.
3. **Decompression**: `ContentStore.get(hash)` queries `file_hash_index.dict_category`; passes it to `ZstdService.decompress` to select the right in-memory dict. `dict_category = ''` means plain zstd (no dict).

## NPM Protocol Compatibility Notes

- `GET /:package` must accept `Accept: application/vnd.npm.install-v1+json` and return abbreviated packument
- All `dist.tarball` URLs in served packuments must be rewritten from upstream URLs to `http://localhost:{REGISTRY_PORT}/{name}/-/{tarball}`
- Tarball response must set `Content-Type: application/octet-stream` and correct `Content-Length` if known
- Publish (`PUT`) stores the base64-decoded tarball + manifest from request body

## Docker

- Base image: `oven/bun:1.2-alpine`
- Runtime deps: `btrfs-progs zstd git iproute2 util-linux`
- `VOLUME ["/storage"]` — mount a host btrfs partition here
- `privileged: true` in compose (needed for btrfs reflink ioctl on bind-mounted volumes)
- Use `STORAGE_MODE=folder` for non-btrfs development

## Verification Plan

1. **Unit**: `bun test` in each package; mock `CommandExecutor` and `FileSystem` for storage tests; use `BunSQLiteClient` for in-memory DB in crawler/scheduler tests. Include Avro roundtrip tests: `S.encode(PackumentEnvelopeAvro)(sample)` → bytes → `S.decode(PackumentEnvelopeAvro)(bytes)` must equal input. Include per-extension zstd compress/decompress cycle for each dict category.

2. **Integration** (local docker-compose):
   ```bash
   docker-compose up -d postgres redis
   bun run packages/daemon/src/index.ts &
   # Configure npm to use local mirror
   npm set registry http://localhost:4873
   # Install a package — should proxy and cache
   npm install lodash
   # Verify stored on disk
   ls storage/packages/lodash/
   # Kill network, verify still installable
   npm cache clean --force && npm install lodash
   ```

3. **Offline test**: after caching, set `ip route del default` and verify daemon serves packages without upstream access

4. **Reflink test**: install same file content across two packages, run `filefrag -v file1 file2` and confirm they share overlapping physical extents. Do NOT use `stat -c %h` — reflinks create a new inode so `st_nlink` stays at 1 and gives no signal.

5. **Concurrent tarball**: `curl http://localhost:4873/lodash/-/lodash-4.17.21.tgz &` × 4; verify only one generation in logs, all streams complete
