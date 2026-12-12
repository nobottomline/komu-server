# Library update cost and stop

On an iPhone a library update could heat the phone within a minute, and Stop
did not stop it. The embedded JVM runs interpreted (`-Xint`), so work that a
desktop JIT hides is paid in full. This change makes Stop reach the work that
is running and removes the quadratic part of chapter reconciliation. The app
side (when an update may start, energy gates, the default number of parallel
sources) is owned by the Komu app.

## Stop reaches in-flight work

### Source calls

A stop cancels the run's coroutines. That alone did not reach a source's
HTTP call:

- **Rx bridge.** `awaitSingle()` registered `unsubscribe` on the subscription
  that `subscribe(...)` returns. The default `HttpSource` performs
  `Call.execute()`, the body read and the parse synchronously inside
  `subscribe`, so the handler existed only after the work it should cancel
  had finished. The bridge now registers cancellation on the subscriber
  before subscribing; unsubscribing it reaches `Call.cancel()` through the
  subscriptions the operators and `asObservable()` add to it. This is a
  plain upstream bug fix and keeps upstream behaviour otherwise.
- **Blocking calls made elsewhere.** Extensions also call `execute()`
  directly in suspend overrides, or fetch a second page from inside a parser
  (Madara's chapter AJAX, for example). Such a call has no coroutine handle.
  `CoroutineCallCancellationInterceptor` (installed on the shared client, so
  every client an extension derives with `newBuilder()` keeps it) binds a call
  to the job set by `withCancellableCalls` on the calling thread; the job's
  cancellation cancels the call. Outside `withCancellableCalls`, and on
  OkHttp's dispatcher threads, it only proceeds. The updater runs each title
  inside `withCancellableCalls`, so the bound job is per title. A call a
  title enqueues (`Call.await()`) records the title as its owner, and the
  interceptor makes it the owner of OkHttp's thread while the call's
  interceptors run, so their own waits end with the title too. A binding
  cancels only on cancellation and ends when its call fails or the body
  is closed, read to the end or fails to read (at the latest when the title
  ends). `Call.await()` binds the body it returns to the same owner, so a
  suspend source that reads the body after `awaitSuccess()` is covered too.

- **Cloudflare challenges.** On iOS the Cloudflare interceptor hands a
  challenge to the app's local solver endpoint (a FlareSolverr-compatible
  `/v1`) and waits on the caller's thread. That wait runs with
  `runBlockingWithCallOwner`, a child of the title's owner, so a stop
  cancels the solver request and the wait for the shared solver lock; a
  title waiting for another title's solver request polls its own
  cancellation. When the requester is stopped, the titles waiting for its
  result retry (and solve it themselves) instead of failing with its
  cancellation.

OkHttp's `Call.cancel()` aborts the connect, the wait for headers and the
body read. It does not interrupt a system DNS lookup in progress
(`InetAddress.getAllByName`): a worker stuck in one exits when the resolver
returns, and the run stays `CANCELLING` until then. A protected section (below) runs without a call owner, so a call
made there (extension code reached from it) is not cancelled half-way. Parsing a body already in memory (Jsoup, JSON) is not
interruptible; it is bounded by one page. A client an extension builds from
scratch (not from the shared client) is outside the interceptor; the Rx path
still covers its first call.

### Reconciliation and commits

Chapter reconciliation checks for cancellation once per chapter, before the
commit. The database writes of a title (the manga row, the chapter list and
the auto-download enqueue that depends on it) run under `NonCancellable`:
both can rename download folders before their rows commit, and a cancellation
landing between the rename and the commit used to roll the rows back while
the folders stayed renamed. Extension code they need (the manga's fields and
URL, the source's name for a download folder) runs before them, with the
source this fetch used. A stop therefore waits for at most one commit per
running title.

### Run state and the stop contract

`POST /api/v1/update/reset` accepts an optional `runId` form parameter and
returns `{runId, runState}` of the current run after the stop.

- Without `runId` it stops whatever runs (upstream behaviour, and the GraphQL
  `updateStop` mutation).
- With `runId` it stops only that run, and only while it is active. A stop
  for a replaced run, or for one that already ended, changes nothing and
  reports the current run, so a late Stop from an earlier screen never
  cancels a newer run.

An active run becomes `CANCELLING` under the run lock: no job starts after
this and every queued and running job is cancelled. `CANCELLING` is
published at once with `running: true`. `CANCELLED` is published when every
coroutine the stop cancelled (the start coroutine and every source worker)
has completed, so `CANCELLED` means no coroutine of the run is left and
`CANCELLING` means the stop was accepted. Work an extension starts on its
own threads (an interceptor that fetches with `runBlocking` on OkHttp's
dispatcher thread, for instance) belongs to no title and is beyond a stop;
it ends with its own timeouts. If a newer run starts before the
drain ends, the stopped run publishes nothing more.

The status model behind it:

- **Titles.** A stop cancels a run's work but keeps its titles in the
  tracker as they were, so REST, WebSocket and GraphQL (status and
  counters) list the same titles. A stop never erases them; only a newer
  run's start does, under the lock that makes it current, together with
  the previous run's categories and unsent deltas. A stop without an active
  run (a second Stop, GraphQL's `updateStop`) only cancels the jobs queued
  outside a run.
- **Running.** One rule for every API: a run that is `CANCELLING`, or a
  pending or running job that may still run (queued outside a run, or owned
  by a run that is queued or running).
- **Publication.** Every status is taken at the moment it is published,
  under the run lock. A publication that belongs to a run (a stop's, a
  start's, the last job's) carries a precondition checked there: its run
  and phase are still current, and `CANCELLED` is entered in it. A late
  publication can therefore never move a run back or land on a newer run.
  A job records its status delta only together with its ownership check.
- **Ownership.** A stop, or a start that clears the queue, begins a new
  queue generation. Each source worker belongs to the generation its
  channel was created in and owns no job after it, so a worker that ends
  late (a result, a forced status, or a failure that escapes its job and
  fails the worker's flow) changes nothing. A worker's flow failure fails
  its source's remaining jobs and, if they were the last, ends the run like
  any last result. The stop changes state and takes the workers off under
  the run lock; it publishes `CANCELLING` and then cancels them on its own
  coroutine, so a cancellation handler (an extension's call event listener)
  holds up neither the lock nor the stop request.
- **Threads.** A source's work runs on its own view of the I/O pool (whose
  threads do not count against the pool's limit), not on the default pool:
  sources block on I/O, and six blocked workers on a six-core phone would
  otherwise hold every default thread. The stop's coroutine and the HTTP
  handlers run on the I/O pool itself, so they reach the calls whatever the
  blocked source work holds (a view's threads are kotlinx's contract, not a
  separately tested property: the pool's limit is fixed per process).
- **Subscriptions.** The status stream subscribes before it reads its
  opening snapshot and drops emissions the snapshot already covers, so a
  client connecting while a run stops never misses `CANCELLED`. The
  WebSocket's clients come and go together with the shared subscription's
  start and cancellation. The GraphQL stream's first frame is one snapshot
  taken under the run lock; every delta carries its publication's number,
  and a subscriber drops those its snapshot covers.
- **GraphQL deltas.** Deltas waiting for a slow subscriber are merged only
  within one run; after a stop, the jobs queued outside the run that it
  dropped leave them too. GraphQL's status query is one snapshot under the
  run lock.

Clients that predate `CANCELLING` decode it as an unknown, non-terminal state
and keep waiting for `CANCELLED`, which arrives once the workers exit.

Rejected: publishing `CANCELLED` at once and adding a separate "drained"
flag. It would keep a terminal state that does not mean the work stopped,
and every client would have to learn the flag to get the truth. A
non-terminal `CANCELLING` keeps the terminal state honest and stays
compatible.

## Reconciliation cost

`updateChapterListDatabase` searched the stored chapters linearly by url for
every fetched chapter and again by id for every updated chapter: two
`O(F × D)` passes per title, about a million comparisons for two lists of a
thousand chapters, on every update even when nothing changed. Every matched
row was then rewritten.

- `planChapterList` indexes the stored chapters by url once (`putIfAbsent`
  in stored order, which is the first-match rule of the old `find` for
  duplicate urls) and carries the matched stored chapter with each update,
  so the lookup by id is gone. Equivalence with the old search is tested on
  lists of up to two thousand chapters with duplicate urls, renumbering,
  removals and missing upload dates; the url reads per fetched chapter are
  counted and bounded by a constant.
- One update per stored chapter, the last that matched it, at its own
  position (a source's `prepareNewChapter` can turn two fetched urls into
  one stored url; the batch update applied every match, so the last won,
  but it also moved the download folder for every match and could leave it
  where the row does not say). Only rows whose
  written columns change are updated
  (`ChapterListColumns`, comparing values as the database stores them:
  truncated names, the memo's JSON text, and on H2 -0.0 as 0.0). The download-folder check still runs for every
  downloaded chapter, as before. `chaptersLastFetchedAt` is still written on
  every successful fetch: it records the fetch, not a change. The sync
  triggers stamp `last_modified_at` and `version` only when their watched
  columns change, which this update never writes, so skipping identical rows
  changes no observable value.

## Parallel sources

`server.maxSourcesInParallel` (default 6, range 1–20) remains the shared limit
used by `DownloadManager`. A separate `server.maxUpdateSourcesInParallel`
setting (`protoNumber = 98`, default `0`, range `0..20`) controls library update
parallelism independently:

- `0` inherits `server.maxSourcesInParallel` (100% backward compatible with
  existing configs).
- `1..20` overrides only the updater's semaphore permits without changing
  `DownloadManager`'s concurrency, so the iOS app can cap updates (e.g. `2`)
  without throttling multi-source downloads.

## Compact update status WebSocket (`?mode=delta`)

`ws /api/v1/update` accepts an opt-in `?mode=delta` query parameter:

- Clients without `mode=delta` keep receiving legacy `UpdateStatus` frames
  unchanged.
- Every WebSocket client (both legacy and delta) subscribes directly to
  `Updater.subscribeStatusEmissions`, which atomically registers the client and
  captures its opening snapshot under `Updater.runLock`. There is no separate
  async broadcast collector startup race, so even the first connected client
  receives every subsequent transition (`CANCELLING`, `CANCELLED`, `COMPLETED`,
  `FAILED`) in strict FIFO order after its opening snapshot.
- `"STATUS"` captures and enqueues its snapshot via
  `Updater.captureStatusForListener` under the same `Updater.runLock` ordering
  point as publications, so a `"STATUS"` response is strictly ordered against
  earlier and later transitions and can never overtake `CANCELLING` or stall.
- Each client owns a strictly bounded per-client FIFO queue (`capacity = 64`)
  and awaits Jetty write-completion callbacks (`Session.sendText(..., Callback)`)
  so slow clients exert backpressure on their own queue without delaying other
  clients, `Updater.publish`, or `stopLibraryUpdate`. Overflow evicts only
  ordinary progress frames (retaining the latest trailing progress frame if
  protected transitions fill all slots); if a stalled client overflows the hard
  cap with protected frames (`CANCELLING`, `CANCELLED`, `COMPLETED`, `FAILED`,
  `STATUS`), only that lagging session is immediately closed and removed.
- `Updater` adjusts source parallelism through `DynamicPermitGate`, so lowering
  and raising `maxUpdateSourcesInParallel` takes effect immediately without
  blocking on in-flight sources.
- Delta clients receive `UpdateStatusDeltaFrame` (`frameType` `"snapshot"` or
  `"delta"`, `running`, `runId`, `runState`, `sequence`, `serverInstanceId`,
  `counts`, `mangaStatuses`, `mangas`).
- A `"delta"` frame is emitted **only** when the client has already received a
  snapshot, `emission.sequence == lastSequence + 1`, `emission.snapshotEpoch`
  is unchanged, and `emission.status.runId == lastRunId`. Any reconnect,
  `"STATUS"` command, new run, queue clear, skipped-set replacement, non-run
  job removal, or sequence gap (including slow-client buffer overflow) emits a
  full `"snapshot"` resync frame so accumulated client state always equals
  `updater.statusDeprecated.value` and `CANCELLING` / `CANCELLED` are never
  dropped.

## Embedded startup trim and tracker safety (v2.4.2502)

- **MyAnimeList search NSFW policy.** `MyAnimeListApi.search(query, allowNsfw = false)`
  omits `nsfw=true` by default; `Track.SearchInput` accepts optional
  `allowNsfw: Boolean = false`, GraphQL `SearchTrackerInput` accepts optional
  `allowNsfw: Boolean? = null`, and `Tracker.search(query, allowNsfw)` passes it
  through while keeping single-argument `search(query)` callers unchanged.
- **Lazy BouncyCastle registration.** `ServerSetup` no longer registers
  `BouncyCastleProvider` eagerly at boot. `ExtensionCryptoProvider.ensureInstalled()`
  registers it idempotently under a lock before extension class loading in both
  `PackageTools.loadExtensionSources` and `ExtensionJarShadowValidator.validate`
  (after artifact identity checks, before `Class.forName`), so neither first
  signed-JAR preflight nor concurrent extension loads see a missing or
  partially registered provider.
- **Lazy `LocalizationHelper`.** `supportedLocales` loads via a thread-safe
  `lazy` delegate on first locale lookup; `initialize()` is a no-op.
- **Skip eager WebUI/JTE on iOS when WebUI is disabled.** When
  `EmbeddedRuntimePlatform.isIOS() && !serverConfig.webUIEnabled.value`,
  `JavalinSetup` skips `WebInterfaceManager.setup(config)` (avoiding its
  coroutine, caches, and update-check cron) and installs `LazyJteFileRenderer`
  so `TemplateEngine.createPrecompiled` is deferred unless a template route is
  actually requested.
- **Conditional `CHECKPOINT SYNC`.** `LibraryCommitGate.publishPrepared` runs
  `CHECKPOINT SYNC` whenever `isMigrating` or `didMutate` (any app migration,
  Exposed DB migration or unverified ledger, extension activation recovery /
  stale marker cleanup, or `LocalSource.register()` DB insert) is `true`.
  `isMigrating` is fail-closed: only an explicit `-Dkomu.library.migrating=false`
  attests a steady-state non-copy launch; absent or unknown values are treated
  as migrating. On a verified steady-state launch with zero startup mutations,
  `CHECKPOINT SYNC` is skipped while `host.prepared()` is still called.
  `didMutate` defaults to `true` so unmigrated callers stay fail-safe.
- **Startup phase timing telemetry.** `StartupPhaseTimer` logs one privacy-safe
  `INFO` line after `javalinSetup()`:
  `Startup phases (ms): config=… koin=… androidCompat=… conf=… db=… localSource=… checkpoint=… javalin=… total=…`.
- **Chapter deletion dequeue overload.** `Chapter.updateChapterListDatabase`
  now calls `DownloadManager.dequeue(DownloadManager.EnqueueInput(chapterIds = chaptersIdsToDelete))`
  so deleted chapter IDs dequeue those exact chapters rather than matching manga IDs.

## Follow-ups

- **GraphQL deltas already taken.** A delta the forwarder already took
  (for a slow subscriber) can still carry a job a stop then dropped; the
  subscriber sees the totals change without a row for it. Upstream's
  subscription has no removal signal.
- **App challenge endpoint.** When a stop closes the connection to the
  app's `/v1` solver endpoint, the Swift task behind it keeps waiting for
  its WebView solve (`CloudflareChallengeEndpoint.swift`); it should be
  cancelled with its client, keeping the shared solve for others.
- **Auto-download after the commit.** With automatic downloads on (off by
  default), the protected section also reads the unread chapters and picks
  the new ones to enqueue, linearly per chapter at a zero limit; a stop
  waits for that too. It could be computed before the section, with the
  enqueue kept for committed chapters.
- **Downloads finishing during a fetch (upstream).** A download that
  finishes after the stored chapters were read can be overwritten by the
  update's `isDownloaded`/`pageCount` when the same fetch also changes the
  chapter. Reading the download state right before the folder move would
  close it.
- **Latest chapter lookup.** `Manga.getLatestChapter` walks the stored
  chapters with `maxByOrNull` before reconciliation starts, with no
  cancellation check; one SQL row would do.
- **Single-title queue.** Upstream's `addMangasToQueue` (GraphQL, and a
  library change of an uninitialized title) queues jobs outside any run
  into the same status list. A run's start drops the previous run's titles
  but keeps these jobs, and a stop cancels them; re-queuing a stopped run's
  title replaces its entry. Komu does not use this queue; separating it
  from the run's status would change the GraphQL contract and is left for
  an upstream-facing change.
- **Rx bridge and raw responses.** `awaitSingle()` goes through Rx
  `single()`, which drops a buffered value when unsubscribed between
  `onNext` and `onCompleted`. No server call site awaits a raw `Response`
  this way (they await parsed models), so nothing is leaked today; a
  closeable-aware bridge is needed before one does.
- **Native HTTP transport.** See `native-http-transport-evaluation.md`.
