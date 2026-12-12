package suwayomi.tachidesk.manga.impl.update

import android.app.Application
import android.content.Context
import eu.kanade.tachiyomi.network.interceptor.withCancellableCalls
import eu.kanade.tachiyomi.source.model.UpdateStrategy
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.consumeAsFlow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onCompletion
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.job
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import suwayomi.tachidesk.global.impl.sync.SyncManager
import suwayomi.tachidesk.manga.impl.Category
import suwayomi.tachidesk.manga.impl.CategoryManga
import suwayomi.tachidesk.manga.impl.Manga
import suwayomi.tachidesk.manga.model.dataclass.CategoryDataClass
import suwayomi.tachidesk.manga.model.dataclass.IncludeOrExclude
import suwayomi.tachidesk.manga.model.dataclass.MangaDataClass
import suwayomi.tachidesk.manga.model.table.MangaStatus
import suwayomi.tachidesk.server.serverConfig
import suwayomi.tachidesk.util.HAScheduler
import suwayomi.tachidesk.util.sampleWhenPending
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.util.Date
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.seconds

class Updater internal constructor(
    sharedMaxSourcesInParallel: StateFlow<Int>,
    updateMaxSourcesInParallel: StateFlow<Int>,
) : IUpdater {
    constructor() : this(
        sharedMaxSourcesInParallel = serverConfig.maxSourcesInParallel,
        updateMaxSourcesInParallel = serverConfig.maxUpdateSourcesInParallel,
    )

    private val logger = KotlinLogging.logger {}
    private val notifyFlowScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    private val notifyFlow = Channel<Unit>(Channel.CONFLATED)

    // Komu: source work (blocking calls) runs on this view of the I/O pool;
    // a view's threads do not count against the pool's own limit. Each title
    // fetches its details and chapters at once, for at most 20 sources.
    @OptIn(ExperimentalCoroutinesApi::class)
    private val sourceDispatcher = Dispatchers.IO.limitedParallelism(40)

    // Komu: library update runs (see UpdateStatus). A start coroutine lives
    // outside `scope`, which clearing the queue cancels.
    private val startScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val emissionSequence = AtomicLong(0)
    private val serverInstanceId = UUID.randomUUID().toString()

    // Run state, the tracker's membership and the queue change together
    // under this lock: a stop, a replacement and an enqueue never interleave.
    private val runLock = Any()
    private var runId: String? = null
    private var runState: UpdateRunState? = null
    private var startJob: Job? = null

    // The single writer of deprecated statuses: building a status,
    // assigning its sequence and publishing it to the flow and the snapshot
    // happen in one critical section, so sequences reach every subscriber
    // in order and the snapshot is always the last published status.
    private val publishMutex = Mutex()

    /** Test seam: suspends the delta forwarder between taking deltas and emitting them. */
    internal var beforeForward: (suspend () -> Unit)? = null

    /** Test seam: suspends a run as it starts, before it syncs and clears the queue. */
    internal var beforeSync: (suspend (runId: String) -> Unit)? = null

    /** Test seam: suspends a run right before it queues its titles. */
    internal var beforeEnqueue: (suspend (runId: String) -> Unit)? = null

    /** Test seam: suspends a job right before it records its result. */
    internal var beforeJobResult: (suspend (UpdateJob) -> Unit)? = null

    // Komu: buffered, latest wins for a slow subscriber. Statuses are whole
    // snapshots ordered by `sequence`, so a subscriber that falls behind
    // skips stale ones instead of holding up every publication.
    @Deprecated("Replaced with updatesFlow", replaceWith = ReplaceWith("updatesFlow"))
    private val statusFlow =
        MutableSharedFlow<UpdateStatus>(extraBufferCapacity = 64, onBufferOverflow = BufferOverflow.DROP_OLDEST)

    // Komu: subscribed before the snapshot is read, so no emission falls
    // between them (a stop's CANCELLED included); emissions the snapshot
    // already covers are dropped.
    @Deprecated("Replaced with updates", replaceWith = ReplaceWith("updates"))
    override val status: Flow<UpdateStatus> =
        flow {
            var latest = -1L
            statusFlow.onSubscription { emit(_status.value) }.collect { status ->
                if (status.sequence > latest) {
                    latest = status.sequence
                    emit(status)
                }
            }
        }

    // Komu: synchronous per-subscriber status emission hooks ordered directly
    // under `runLock`. Registering a listener and capturing its opening
    // snapshot happen atomically in the same critical section, so no emission
    // (including CANCELLING/CANCELLED) can fall between connect and subscribe,
    // and publications never suspend on slow clients.
    private val statusListeners = mutableListOf<(UpdateStatusEmission) -> Unit>()

    /** Test seam: suspends a `statusEmissions` flow subscriber before forwarding an emission. */
    internal var beforeStatusEmissionForward: (suspend (UpdateStatusEmission) -> Unit)? = null

    override fun subscribeStatusEmissions(
        listener: (UpdateStatusEmission) -> Unit,
    ): Pair<UpdateStatusEmission, () -> Unit> =
        synchronized(runLock) {
            statusListeners.add(listener)
            val opening = latestStatusEmission
            opening to {
                synchronized(runLock) {
                    statusListeners.remove(listener)
                }
            }
        }

    override fun captureStatusForListener(deliver: (UpdateStatusEmission) -> Unit) {
        synchronized(runLock) {
            deliver(latestStatusEmission)
        }
    }

    override val statusEmissions: Flow<UpdateStatusEmission> =
        channelFlow {
            val buffer = BoundedEmissionBuffer(STATUS_EMISSION_QUEUE_CAPACITY)
            val (opening, unsubscribe) =
                subscribeStatusEmissions { emission ->
                    buffer.enqueue(emission)
                }
            try {
                send(opening)
                while (true) {
                    val next = buffer.dequeue() ?: break
                    beforeStatusEmissionForward?.invoke(next)
                    send(next)
                }
            } finally {
                unsubscribe()
                buffer.close()
            }
        }

    override fun currentStatusEmission(): UpdateStatusEmission = synchronized(runLock) { latestStatusEmission }

    // Komu: each delta carries the number of the publication that made it.
    private val updatesFlow = MutableSharedFlow<Pair<Long, UpdateUpdates>>()

    // Komu: subscribed before the first frame is taken, which is one snapshot
    // (the delta's and the full status's running state agree); deltas the
    // snapshot already covers (published up to it, still on their way) are
    // dropped.
    override val updates: Flow<UpdateUpdates> =
        flow {
            var latest = -1L
            updatesFlow.onSubscription { emit(initialUpdates()) }.collect { (publication, delta) ->
                if (publication > latest) {
                    latest = publication
                    emit(delta)
                }
            }
        }

    private fun initialUpdates(): Pair<Long, UpdateUpdates> =
        synchronized(runLock) {
            val running = isRunningLocked()
            val snapshot = synchronized(deltaLock) { getUpdates(running) }.copy(initial = getStatus().copy(isRunning = running))
            updatesPublication to snapshot
        }

    // The number of the latest publication (guarded by `runLock`).
    private var updatesPublication = 0L

    // Komu: the deltas waiting for a slow `updates` subscriber, merged in
    // publication order (guarded by `publishMutex`). One forwarder delivers
    // them, so a subscriber's backpressure stays with the forwarder and no
    // title's latest state is lost or reordered.
    private var pendingUpdates: UpdateUpdates? = null
    private var pendingUpdatesPublication = 0L

    // The run and queue generation the waiting deltas belong to.
    private var pendingUpdatesKey: Pair<String?, Long>? = null
    private val updatesPending = Channel<Unit>(Channel.CONFLATED)

    init {
        notifyFlowScope.launch {
            for (signal in updatesPending) {
                val next =
                    publishMutex.withLock {
                        pendingUpdates?.let { pendingUpdatesPublication to it }.also { pendingUpdates = null }
                    } ?: continue
                beforeForward?.invoke()
                updatesFlow.emit(next)
            }
        }
    }

    init {
        // has to be in its own scope (notifyFlowScope), otherwise, the collection gets canceled due to canceling the scopes (scope) children in the reset function
        notifyFlowScope.launch {
            notifyFlow.receiveAsFlow().sampleWhenPending(1.seconds).collect {
                updateStatus(immediate = true)
            }
        }
    }

    private val _status = MutableStateFlow(UpdateStatus(serverInstanceId = serverInstanceId))
    override val statusDeprecated = _status.asStateFlow()

    // Komu: incremented under `runLock` whenever the set of tracked/skipped
    // titles undergoes a structural change (new run, queue clear, skipped-set
    // replacement, single-manga enqueue, or non-run job removal).
    private var snapshotEpoch = 0L
    private var lastPublishedRunState: Pair<String?, UpdateRunState?>? = null
    private var latestStatusEmission =
        UpdateStatusEmission(_status.value, emptyList(), snapshotEpoch = 0L, isProtectedTransition = false)

    // Komu: the deltas since the last publication. Recording one, and
    // taking them for a publication (read, then clear), happen under
    // `deltaLock`, so a delta recorded meanwhile goes to the next
    // publication instead of being cleared unseen.
    private val deltaLock = Any()
    private val mangaUpdates = ConcurrentHashMap<Int, UpdateJob>()
    private val categoryUpdates = ConcurrentHashMap<Int, CategoryUpdateJob>()

    /** Test seam: runs while a publication holds the deltas it took, before it clears them. */
    internal var whileTakingDeltas: (() -> Unit)? = null
    private var updateStatusCategories: Map<CategoryUpdateStatus, List<CategoryDataClass>> = emptyMap()
    private var updateStatusSkippedMangas: List<MangaDataClass> = emptyList()

    private val tracker = ConcurrentHashMap<Int, UpdateJob>()
    private val updateChannels = ConcurrentHashMap<String, Channel<UpdateJob>>()

    private val permitGate =
        DynamicPermitGate(
            effectiveUpdateParallelism(
                sharedMaxSourcesInParallel.value,
                updateMaxSourcesInParallel.value,
            ),
        )

    internal val currentMaxSourcesInParallel: Int
        get() = permitGate.currentLimit

    internal val availableUpdatePermits: Int
        get() = permitGate.availablePermits

    private val lastUpdateKey = "lastGlobalUpdate"
    private val lastAutomatedUpdateKey = "lastAutomatedGlobalUpdate"
    private val preferences = Injekt.get<Application>().getSharedPreferences("server_util", Context.MODE_PRIVATE)

    private var currentUpdateTaskId = ""

    init {
        serverConfig.subscribeTo(serverConfig.globalUpdateInterval, ::scheduleUpdateTask)
        serverConfig.subscribeTo(
            combine(
                sharedMaxSourcesInParallel,
                updateMaxSourcesInParallel,
            ) { sharedLimit, updateLimit ->
                effectiveUpdateParallelism(sharedLimit, updateLimit)
            }.distinctUntilChanged(),
            { newMaxPermits ->
                permitGate.setLimit(newMaxPermits)
            },
            ignoreInitialValue = false,
        )
    }

    override fun getLastUpdateTimestamp(): Long = preferences.getLong(lastUpdateKey, 0)

    fun saveLastUpdateTimestamp() {
        preferences.edit().putLong(lastUpdateKey, System.currentTimeMillis()).apply()
    }

    fun getLastAutomatedUpdateTimestamp(): Long = preferences.getLong(lastAutomatedUpdateKey, 0)

    fun saveLastAutomatedUpdateTimestamp() {
        preferences.edit().putLong(lastAutomatedUpdateKey, System.currentTimeMillis()).apply()
    }

    override fun deleteLastAutomatedUpdateTimestamp() {
        preferences.edit().remove(lastAutomatedUpdateKey).apply()
    }

    private fun autoUpdateTask() {
        try {
            val lastAutomatedUpdate = getLastAutomatedUpdateTimestamp()
            saveLastAutomatedUpdateTimestamp()

            if (getStatus().isRunning) {
                logger.debug { "Global update is already in progress" }
                return
            }

            logger.info {
                "Trigger global update (interval= ${serverConfig.globalUpdateInterval.value}h, lastAutomatedUpdate= ${Date(
                    lastAutomatedUpdate,
                )})"
            }
            addCategoriesToUpdateQueue(Category.getCategoryList(), clear = true, forceAll = false)
        } catch (e: Exception) {
            logger.error(e) { "autoUpdateTask: failed due to" }
        }
    }

    @OptIn(DelicateCoroutinesApi::class)
    fun scheduleUpdateTask() {
        HAScheduler.deschedule(currentUpdateTaskId)

        val isAutoUpdateDisabled = serverConfig.globalUpdateInterval.value == 0.0
        if (isAutoUpdateDisabled) {
            return
        }

        val updateInterval = serverConfig.globalUpdateInterval.value.hours.inWholeMilliseconds
        val lastAutomatedUpdate = getLastAutomatedUpdateTimestamp()
        val isInitialScheduling = lastAutomatedUpdate == 0L

        val timeToNextExecution =
            if (!isInitialScheduling) {
                (updateInterval - (System.currentTimeMillis() - lastAutomatedUpdate)).mod(updateInterval)
            } else {
                updateInterval
            }

        if (isInitialScheduling) {
            saveLastAutomatedUpdateTimestamp()
        }

        val wasPreviousUpdateTriggered =
            System.currentTimeMillis() - (
                if (!isInitialScheduling) lastAutomatedUpdate else System.currentTimeMillis()
            ) < updateInterval
        if (!wasPreviousUpdateTriggered) {
            GlobalScope.launch {
                autoUpdateTask()
            }
        }

        currentUpdateTaskId = HAScheduler.schedule(::autoUpdateTask, updateInterval, timeToNextExecution, "global-update")
    }

    /**
     * Komu: whether update work runs, for every API alike: a stopping run
     * (CANCELLING) until its workers exit, and every pending or running job
     * that may still run. The titles of a stopped run stay listed as they
     * were at the stop, but no longer run.
     */
    private fun isRunningLocked(): Boolean =
        runState == UpdateRunState.CANCELLING ||
            tracker.values.any { job ->
                (job.status == JobStatus.PENDING || job.status == JobStatus.RUNNING) &&
                    (job.runId == null || (job.runId == runId && (runState == UpdateRunState.QUEUED || runState == UpdateRunState.RUNNING)))
            }

    private fun isRunning(): Boolean = synchronized(runLock) { isRunningLocked() }

    private fun currentRunId(): String? = synchronized(runLock) { runId }

    private fun isQueued(id: String): Boolean = synchronized(runLock) { runId == id && runState == UpdateRunState.QUEUED }

    private fun getStatus(
        categories: List<CategoryUpdateJob>,
        mangas: List<UpdateJob>,
        running: Boolean? = null,
        addInitial: Boolean? = false,
    ): UpdateUpdates =
        UpdateUpdates(
            running ?: isRunning(),
            categories,
            mangas,
            tracker.size,
            tracker.values.count { it.status == JobStatus.COMPLETE || it.status == JobStatus.FAILED },
            this.updateStatusCategories[CategoryUpdateStatus.SKIPPED]?.size ?: 0,
            this.updateStatusSkippedMangas.size,
            if (addInitial == true) getStatus() else null,
        )

    // Komu: one snapshot, under the run lock (titles, counters and running agree).
    override fun getStatus(): UpdateUpdates = synchronized(runLock) { getStatusLocked() }

    private fun getStatusLocked(): UpdateUpdates =
        getStatus(
            this.updateStatusCategories[CategoryUpdateStatus.UPDATING]
                ?.map {
                    CategoryUpdateJob(
                        it,
                        CategoryUpdateStatus.UPDATING,
                    )
                }.orEmpty(),
            tracker.values.toList(),
        )

    private fun getUpdates(
        running: Boolean? = null,
        addInitial: Boolean? = null,
    ): UpdateUpdates =
        getStatus(
            categoryUpdates.values.toList(),
            mangaUpdates.values.toList(),
            running,
            addInitial = addInitial,
        )

    /**
     * Pass "isRunning" to force a specific running state
     */
    internal suspend fun updateStatus(
        immediate: Boolean = false,
        categoryUpdates: List<CategoryUpdateJob> = emptyList(),
        mangaUpdates: List<UpdateJob> = emptyList(),
        isRunning: Boolean? = null,
    ) {
        recordDeltas(mangaUpdates, categoryUpdates)

        if (immediate) {
            publish(isRunning)
            return
        }

        notifyFlow.send(Unit)
    }

    private fun recordDeltas(
        mangaUpdates: List<UpdateJob>,
        categoryUpdates: List<CategoryUpdateJob> = emptyList(),
    ) {
        synchronized(deltaLock) {
            mangaUpdates.forEach { this.mangaUpdates[it.manga.id] = it }
            categoryUpdates.forEach { this.categoryUpdates[it.category.id] = it }
        }
    }

    /** Everything one status says, captured together under the run lock. */
    private class StatusSnapshot(
        val runId: String?,
        val runState: UpdateRunState?,
        val jobs: List<UpdateJob>,
        val categories: Map<CategoryUpdateStatus, List<CategoryDataClass>>,
        val skipped: List<MangaDataClass>,
    )

    private fun captureLocked() =
        StatusSnapshot(runId, runState, tracker.values.toList(), updateStatusCategories, updateStatusSkippedMangas)

    /** Test seam: suspends a stop's publications. */
    internal var beforeCapturedPublish: (suspend () -> Unit)? = null

    /**
     * Publishes the next emission: the status as it is at this moment. When
     * [precondition] is given it runs first, under the same lock, and the
     * publication is skipped unless it holds (a stop publishes only while
     * its run is current, and moves it to CANCELLED right there). No
     * publication carries a status taken earlier, so a late one can never
     * move a run back.
     *
     * The check, the snapshot, the sequence and the emission happen under
     * the publication mutex and the run lock together. The status flow is
     * buffered (`tryEmit`) and the deltas go through the forwarder, so the
     * order holds and no subscriber holds up a publication.
     */
    private suspend fun publish(
        isRunning: Boolean?,
        precondition: (() -> Boolean)? = null,
    ) {
        publishMutex.withLock {
            val (key, updates, publication) =
                synchronized(runLock) {
                    if (precondition != null && !precondition()) return
                    val snapshot = captureLocked()
                    val running = snapshot.runState == UpdateRunState.CANCELLING || (isRunning ?: isRunningLocked())
                    val status =
                        UpdateStatus(snapshot.categories, snapshot.jobs, snapshot.skipped, running).copy(
                            runId = snapshot.runId,
                            runState = snapshot.runState,
                            sequence = emissionSequence.incrementAndGet(),
                            serverInstanceId = serverInstanceId,
                        )
                    val updates =
                        synchronized(deltaLock) {
                            getUpdates(running).also {
                                whileTakingDeltas?.invoke()
                                this.mangaUpdates.clear()
                                this.categoryUpdates.clear()
                            }
                        }
                    val runStateKey = snapshot.runId to snapshot.runState
                    val isStateTransition =
                        runStateKey != lastPublishedRunState &&
                            (snapshot.runState == UpdateRunState.CANCELLING || snapshot.runState?.isTerminal == true)
                    lastPublishedRunState = runStateKey
                    val emission =
                        UpdateStatusEmission(
                            status = status,
                            changedJobs = updates.mangaUpdates,
                            snapshotEpoch = snapshotEpoch,
                            isProtectedTransition = isStateTransition,
                        )
                    latestStatusEmission = emission
                    _status.update { status }
                    statusFlow.tryEmit(status)
                    statusListeners.forEach { listener -> listener(emission) }
                    Triple(snapshot.runId to queueGeneration, updates, ++updatesPublication)
                }
            // Deltas waiting for a slow subscriber are never merged across runs;
            // after a stop (a new queue generation) the jobs queued outside the
            // run that it dropped leave them too.
            val (runKey, generation) = key
            val waiting =
                pendingUpdates?.takeIf { pendingUpdatesKey?.first == runKey }?.let { pending ->
                    if (pendingUpdatesKey?.second == generation) {
                        pending
                    } else {
                        pending.copy(mangaUpdates = pending.mangaUpdates.filter { it.runId != null })
                    }
                }
            pendingUpdates = waiting?.then(updates) ?: updates
            pendingUpdatesKey = key
            pendingUpdatesPublication = publication
        }
        updatesPending.trySend(Unit)
    }

    /** This delta followed by [next]: [next]'s totals, the latest job per title and category. */
    private fun UpdateUpdates.then(next: UpdateUpdates): UpdateUpdates =
        next.copy(
            categoryUpdates = (categoryUpdates + next.categoryUpdates).associateBy { it.category.id }.values.toList(),
            mangaUpdates = (mangaUpdates + next.mangaUpdates).associateBy { it.manga.id }.values.toList(),
            initial = next.initial ?: initial,
        )

    // Komu: the queue's generation. A stop, or a start that clears the queue,
    // begins a new one; a worker belongs to the generation its channel was
    // created in and owns nothing after that (guarded by `runLock`).
    private var queueGeneration = 0L

    /**
     * The job may change the tracker: its worker's queue is the current one,
     * and the job belongs to the running run (or to no run).
     */
    private fun ownsLocked(
        job: UpdateJob,
        generation: Long,
    ): Boolean =
        generation == queueGeneration &&
            (job.runId == null || (job.runId == runId && runState == UpdateRunState.RUNNING))

    /** Called under `runLock`: the channel belongs to the current generation. */
    private fun getOrCreateUpdateChannelForLocked(source: String): Channel<UpdateJob> =
        updateChannels.getOrPut(source) {
            logger.debug { "getOrCreateUpdateChannelFor: created channel for $source - channels: ${updateChannels.size + 1}" }
            createUpdateChannel(source, queueGeneration)
        }

    private fun createUpdateChannel(
        source: String,
        generation: Long,
    ): Channel<UpdateJob> {
        val channel = Channel<UpdateJob>(Channel.UNLIMITED)
        channel
            .consumeAsFlow()
            .onEach { job ->
                permitGate.withPermit {
                    process(job, generation)
                }
            }.catch {
                logger.error(it) { "Error during updates (source: $source)" }
                handleChannelUpdateFailure(source, generation)
            }.onCompletion { updateChannels.remove(source, channel) }
            .launchIn(scope)
        return channel
    }

    /**
     * Fails the source's pending and running jobs that this worker still
     * owns, and ends the run if they were its last. (Upstream failed every
     * job not already failed, of any source, and never ended the run.)
     */
    private suspend fun handleChannelUpdateFailure(
        source: String,
        generation: Long,
    ) {
        val (failed, wasLastJob) =
            synchronized(runLock) {
                val failed =
                    tracker.values
                        .filter { job ->
                            job.manga.sourceId == source &&
                                (job.status == JobStatus.PENDING || job.status == JobStatus.RUNNING) &&
                                ownsLocked(job, generation)
                        }.map { it.copy(status = JobStatus.FAILED) }
                failed.forEach { tracker[it.manga.id] = it }
                recordDeltas(failed)
                failed to tracker.values.none { it.status == JobStatus.PENDING || it.status == JobStatus.RUNNING }
            }
        if (failed.isEmpty()) {
            updateStatus()
            return
        }
        publishResult(failed.first(), generation, wasLastJob)
    }

    private suspend fun process(
        job: UpdateJob,
        generation: Long,
    ) {
        // A job of a stopped or replaced run, or of a cancelled queue,
        // neither runs nor publishes. Ownership, the tracker and the delta
        // change together: a stop never leaves this job's state behind.
        synchronized(runLock) {
            if (!ownsLocked(job, generation)) return
            val started = job.copy(status = JobStatus.RUNNING)
            tracker[job.manga.id] = started
            recordDeltas(listOf(started))
        }
        updateStatus()

        val result =
            try {
                logger.info { "Updating ${job.manga}" }
                // Komu: a stop cancels this job, and with it the source's
                // blocking HTTP calls (see `withCancellableCalls`). Sources
                // block on I/O, so they run on their own I/O threads: blocked
                // workers take no thread of the default pool or of the I/O
                // pool, which the stop and the request handlers use.
                withContext(sourceDispatcher) {
                    withCancellableCalls {
                        Manga.updateMangaAndChapters(
                            job.manga.id,
                            updateManga = serverConfig.updateMangas.value || !job.manga.initialized,
                        )
                    }
                }
                job.copy(status = JobStatus.COMPLETE)
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                // A call cancelled by a stop fails as an IOException: the stop is the outcome.
                currentCoroutineContext().ensureActive()
                logger.error(e) { "Error while updating ${job.manga}" }
                job.copy(status = JobStatus.FAILED)
            }
        beforeJobResult?.invoke(job)

        val wasLastJob =
            synchronized(runLock) {
                if (!ownsLocked(job, generation)) return
                tracker[job.manga.id] = result
                recordDeltas(listOf(result))
                tracker.values.none { it.status == JobStatus.PENDING || it.status == JobStatus.RUNNING }
            }

        publishResult(job, generation, wasLastJob)
    }

    /** Publishes a job's result; the last one ends its run. */
    private suspend fun publishResult(
        job: UpdateJob,
        generation: Long,
        wasLastJob: Boolean,
    ) {
        // in case this is the last update job, the running flag has to be true, before it gets set to false, to be able
        // to properly clear the dataloader store in UpdateType
        if (!wasLastJob) {
            updateStatus()
            return
        }
        // Komu: forced only while the job's run is still the one running.
        publish(isRunning = true) { ownsLocked(job, generation) }

        if (job.runId == null) {
            updateStatus()
            return
        }
        // Transition to COMPLETED and publish to all subscribers atomically under runLock.
        publish(isRunning = null) {
            val current = runId == job.runId && runState == UpdateRunState.RUNNING
            if (current) runState = UpdateRunState.COMPLETED
            current
        }
    }

    override fun addCategoriesToUpdateQueue(
        categories: List<CategoryDataClass>,
        clear: Boolean?,
        forceAll: Boolean,
    ) {
        startLibraryUpdate(categories, clear, forceAll)
    }

    override fun startLibraryUpdate(
        categories: List<CategoryDataClass>,
        clear: Boolean?,
        forceAll: Boolean,
    ): String {
        val id = UUID.randomUUID().toString()
        val replacedStart =
            synchronized(runLock) {
                // A newer run replaces the previous one's start.
                val replaced = startJob
                runId = id
                runState = UpdateRunState.QUEUED
                // The previous run's titles, categories and unsent deltas leave
                // with it, together with the ownership: none of them shows under
                // this run, even if it is stopped before it queues its own.
                dropOtherRunsLocked(keep = id)
                startJob =
                    startScope.launch {
                        try {
                            queueLibraryUpdate(id, categories, clear, forceAll)
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            logger.error(e) { "Library update $id could not start" }
                            publish(isRunning = false) {
                                val current =
                                    runId == id && (runState == UpdateRunState.QUEUED || runState == UpdateRunState.RUNNING)
                                if (current) runState = UpdateRunState.FAILED
                                current
                            }
                        }
                    }
                replaced
            }
        // Outside the lock: cancellation runs handlers (a call's cancel and
        // its event listeners) that must not hold up the updater.
        replacedStart?.cancel()
        return id
    }

    private suspend fun queueLibraryUpdate(
        id: String,
        categories: List<CategoryDataClass>,
        clear: Boolean?,
        forceAll: Boolean,
    ) {
        run {
            beforeSync?.invoke(id)
            SyncManager.ensureSync()

            saveLastUpdateTimestamp()

            // Stopped (or replaced) while syncing: nothing is queued.
            if (!isQueued(id)) return

            if (clear == true) {
                val cleared =
                    synchronized(runLock) {
                        if (!(runId == id && runState == UpdateRunState.QUEUED)) return
                        clearQueueLocked()
                    }
                cleared.cancel()
                publish(isRunning = false) { runId == id && runState == UpdateRunState.QUEUED }
            }

            val includeInUpdateStatusToCategoryMap = categories.groupBy { it.includeInUpdate }
            val excludedCategories = includeInUpdateStatusToCategoryMap[IncludeOrExclude.EXCLUDE].orEmpty()
            val includedCategories = includeInUpdateStatusToCategoryMap[IncludeOrExclude.INCLUDE].orEmpty()
            val unsetCategories = includeInUpdateStatusToCategoryMap[IncludeOrExclude.UNSET].orEmpty()
            val categoriesToUpdate =
                if (forceAll) {
                    categories
                } else {
                    includedCategories.ifEmpty { unsetCategories }
                }
            val skippedCategories = categories.subtract(categoriesToUpdate.toSet()).toList()
            val updateStatusCategories =
                mapOf(
                    Pair(CategoryUpdateStatus.UPDATING, categoriesToUpdate),
                    Pair(CategoryUpdateStatus.SKIPPED, skippedCategories),
                )

            logger.debug { "Updating categories: '${categoriesToUpdate.joinToString("', '") { it.name }}'" }

            val categoriesToUpdateMangas =
                categoriesToUpdate
                    .flatMap { CategoryManga.getCategoryMangaList(it.id) }
                    .distinctBy { it.id }
            val mangasToCategoriesMap = CategoryManga.getMangasCategories(categoriesToUpdateMangas.map { it.id })
            val mangasToUpdate =
                categoriesToUpdateMangas
                    .asSequence()
                    .filter { it.updateStrategy == UpdateStrategy.ALWAYS_UPDATE }
                    .filter {
                        if (serverConfig.excludeUnreadChapters.value) {
                            (it.unreadCount ?: 0L) == 0L
                        } else {
                            true
                        }
                    }.filter {
                        if (it.initialized && serverConfig.excludeNotStarted.value) {
                            it.lastReadAt != null
                        } else {
                            true
                        }
                    }.filter {
                        if (serverConfig.excludeCompleted.value) {
                            it.status != MangaStatus.COMPLETED.name
                        } else {
                            true
                        }
                    }.filter {
                        forceAll ||
                            !excludedCategories.any { category ->
                                mangasToCategoriesMap[it.id]?.contains(category) == true
                            }
                    }.toList()
            val skippedMangas = categoriesToUpdateMangas.subtract(mangasToUpdate.toSet()).toList()

            beforeEnqueue?.invoke(id)

            // The decision and the queueing happen under the run lock: a stop
            // or a newer run either comes before (nothing is queued) or after
            // (it clears what was queued).
            if (mangasToUpdate.isEmpty()) {
                // In case no manga gets updated and no update job was running before,
                // transition to COMPLETED and publish atomically under runLock so no
                // replacement run can observe COMPLETED before subscribers receive it.
                publish(isRunning = null) {
                    val current = runId == id && runState == UpdateRunState.QUEUED
                    if (current) {
                        this@Updater.updateStatusCategories = updateStatusCategories
                        this@Updater.updateStatusSkippedMangas = skippedMangas
                        snapshotEpoch++
                        runState = UpdateRunState.COMPLETED
                    }
                    current
                }
                return
            }

            synchronized(runLock) {
                if (!(runId == id && runState == UpdateRunState.QUEUED)) return
                this@Updater.updateStatusCategories = updateStatusCategories
                this@Updater.updateStatusSkippedMangas = skippedMangas
                snapshotEpoch++
                runState = UpdateRunState.RUNNING
                val ordered = mangasToUpdate.sortedWith(compareBy(String.CASE_INSENSITIVE_ORDER, MangaDataClass::title))
                // create all jobs before queueing them so that the client can calculate the progress right from the start
                ordered.forEach { tracker[it.id] = UpdateJob(it, runId = id) }
                ordered.forEach { addMangaToQueueLocked(it, id) }
                // Recorded with the queue: a stop clears both or neither.
                recordDeltas(
                    mangaUpdates = ordered.map { UpdateJob(it, runId = id) },
                    categoryUpdates =
                        updateStatusCategories[CategoryUpdateStatus.UPDATING]
                            ?.map { CategoryUpdateJob(it, CategoryUpdateStatus.UPDATING) }
                            .orEmpty(),
                )
            }

            updateStatus()
        }
    }

    override fun addMangasToQueue(mangas: List<MangaDataClass>) {
        synchronized(runLock) {
            if (mangas.isNotEmpty()) snapshotEpoch++
            // create all manga update jobs before adding them to the queue so that the client is able to calculate the
            // progress properly right form the start
            mangas.forEach { tracker[it.id] = UpdateJob(it) }
            mangas.forEach { addMangaToQueueLocked(it, runId = null) }
        }
    }

    private fun addMangaToQueueLocked(
        manga: MangaDataClass,
        runId: String?,
    ) {
        val updateChannel = getOrCreateUpdateChannelForLocked(manga.sourceId)
        scope.launch {
            updateChannel.send(UpdateJob(manga, runId = runId))
        }
    }

    override fun reset() {
        stopLibraryUpdate(runId = null)
    }

    /**
     * Komu: a stop. It ends the current run, or run [runId] only while that
     * run is current (a stale stop changes nothing), and returns the run
     * and state it leaves.
     *
     * Under the run lock, an active run becomes CANCELLING and its queue is
     * cancelled: no job starts after this, the running ones are cancelled
     * together with their HTTP calls, and the run's titles stay listed as
     * they were. CANCELLING is published at once, and CANCELLED once every
     * cancelled coroutine (the start and every source worker) has exited,
     * so CANCELLED means no work of the run is left. A stop never erases a
     * run's titles (only a newer run does): without an active run it only
     * cancels the jobs queued outside a run.
     */
    override fun stopLibraryUpdate(runId: String?): LibraryUpdateStopped {
        val stop =
            synchronized(runLock) {
                val current = this.runId
                if (runId != null && runId != current) return LibraryUpdateStopped(current, runState)
                val active = current != null && (runState == UpdateRunState.QUEUED || runState == UpdateRunState.RUNNING)
                // A targeted stop of a run that already ended leaves the queue alone.
                if (runId != null && !active) return LibraryUpdateStopped(current, runState)
                if (active) runState = UpdateRunState.CANCELLING
                // The start stops too: nothing is queued after this.
                val start = startJob
                startJob = null
                // A stop never erases a run's titles: only a newer run does.
                val detached = detachQueueLocked(listOfNotNull(start))
                Stop(current, active, detached, LibraryUpdateStopped(current, runState))
            }
        // Outside `scope`: a start right after the stop clears `scope`, and
        // the stop's statuses must still be published (while it is current).
        // The work is cancelled there too, after CANCELLING is out, and off
        // the caller's thread: cancellation runs handlers (a call's cancel
        // and its event listeners) that must not hold up the stop. No job
        // starts meanwhile: the workers already own nothing.
        // On the I/O pool: a stop must run even when source work holds every
        // thread of the default pool.
        notifyFlowScope.launch(Dispatchers.IO) {
            beforeCapturedPublish?.invoke()
            publish(isRunning = null) { this@Updater.runId == stop.runId }
            stop.detached.cancel()
            if (!stop.active) return@launch
            stop.detached.jobs.joinAll()
            publish(isRunning = null) {
                val current = this@Updater.runId == stop.runId && runState == UpdateRunState.CANCELLING
                if (current) runState = UpdateRunState.CANCELLED
                current
            }
        }
        return stop.result
    }

    private class Stop(
        val runId: String?,
        val active: Boolean,
        val detached: DetachedQueue,
        val result: LibraryUpdateStopped,
    )

    /** Work taken off the queue under the run lock, cancelled after it. */
    private class DetachedQueue(
        val jobs: List<Job>,
        private val channels: List<Channel<UpdateJob>>,
    ) {
        fun cancel() {
            jobs.forEach { it.cancel() }
            channels.forEach { it.cancel() }
        }
    }

    /**
     * Begins a new queue generation: the current workers, their channels and
     * the jobs queued outside a run are taken off (no worker owns anything
     * from here on), to be cancelled after the lock. The run's titles and
     * deltas stay.
     */
    private fun detachQueueLocked(extraJobs: List<Job> = emptyList()): DetachedQueue {
        queueGeneration++
        val jobs = extraJobs + scope.coroutineContext.job.children
        val channels = updateChannels.values.toList()
        updateChannels.clear()
        val removedUnowned = tracker.values.removeIf { it.runId == null }
        if (removedUnowned) snapshotEpoch++
        synchronized(deltaLock) { mangaUpdates.values.removeIf { it.runId == null } }
        return DetachedQueue(jobs, channels)
    }

    /** Removes what belongs to runs other than [keep] (jobs queued outside a run stay). */
    private fun dropOtherRunsLocked(keep: String) {
        snapshotEpoch++
        tracker.values.removeIf { it.runId != null && it.runId != keep }
        synchronized(deltaLock) {
            mangaUpdates.values.removeIf { it.runId != null && it.runId != keep }
            categoryUpdates.clear()
        }
        updateStatusCategories = emptyMap()
        updateStatusSkippedMangas = emptyList()
    }

    /** Takes the queued and running jobs off and clears the run's state; the caller cancels them. */
    private fun clearQueueLocked(): DetachedQueue {
        val detached = detachQueueLocked()
        snapshotEpoch++
        tracker.clear()
        synchronized(deltaLock) {
            this.mangaUpdates.clear()
            this.categoryUpdates.clear()
        }
        this.updateStatusCategories = emptyMap()
        this.updateStatusSkippedMangas = emptyList()
        return detached
    }

    /**
     * Komu: per-subscriber buffer for [statusEmissions]. Overflow evicts only
     * ordinary progress frames, preserving all protected transitions in order
     * and retaining the single latest trailing progress frame if protected
     * transitions fill the queue.
     */
    private class BoundedEmissionBuffer(
        private val capacity: Int,
    ) {
        private val lock = Any()
        private val items = ArrayDeque<UpdateStatusEmission>()
        private var trailingProgress: UpdateStatusEmission? = null
        private var closed = false
        private val wake = Channel<Unit>(Channel.CONFLATED)

        fun enqueue(emission: UpdateStatusEmission) {
            val added =
                synchronized(lock) {
                    if (closed) return@synchronized false
                    if (items.size >= capacity) {
                        val evictIdx = items.indexOfFirst { !it.isProtectedTransition }
                        if (evictIdx >= 0) {
                            items.removeAt(evictIdx)
                        } else if (!emission.isProtectedTransition) {
                            trailingProgress = emission
                            return@synchronized true
                        }
                    }
                    items.addLast(emission)
                    if (trailingProgress != null && emission.status.sequence >= trailingProgress!!.status.sequence) {
                        trailingProgress = null
                    }
                    true
                }
            if (added) wake.trySend(Unit)
        }

        suspend fun dequeue(): UpdateStatusEmission? {
            while (true) {
                val next =
                    synchronized(lock) {
                        when {
                            items.isNotEmpty() -> {
                                val first = items.removeFirst()
                                val trailing = trailingProgress
                                if (trailing != null && items.size < capacity) {
                                    items.addLast(trailing)
                                    trailingProgress = null
                                }
                                first
                            }

                            trailingProgress != null -> {
                                trailingProgress.also { trailingProgress = null }
                            }

                            closed -> {
                                return null
                            }

                            else -> {
                                null
                            }
                        }
                    }
                if (next != null) return next
                if (wake.receiveCatching().isClosed) {
                    return synchronized(lock) {
                        items.removeFirstOrNull() ?: trailingProgress.also { trailingProgress = null }
                    }
                }
            }
        }

        fun close() {
            synchronized(lock) {
                closed = true
                items.clear()
                trailingProgress = null
            }
            wake.close()
        }
    }

    /**
     * Komu: dynamic concurrency gate whose target limit can be lowered or
     * raised immediately without blocking the config subscriber on in-flight
     * sources.
     */
    internal class DynamicPermitGate(
        initialLimit: Int,
        private val beforeNotifyWaiter: (() -> Unit)? = null,
    ) {
        private enum class WaiterState {
            WAITING,
            GRANTED,
            CANCELLED,
        }

        private class Waiter {
            var state: WaiterState = WaiterState.WAITING
            val signal = CompletableDeferred<Unit>()
        }

        private val lock = Any()
        private var limit: Int = initialLimit
        private var inUse: Int = 0
        private val waiters = ArrayDeque<Waiter>()

        val currentLimit: Int
            get() = synchronized(lock) { limit }

        val availablePermits: Int
            get() = synchronized(lock) { (limit - inUse).coerceAtLeast(0) }

        fun setLimit(newLimit: Int) {
            val toWake = mutableListOf<Waiter>()
            synchronized(lock) {
                limit = newLimit
                while (inUse < limit && waiters.isNotEmpty()) {
                    val next = waiters.removeFirst()
                    if (next.state == WaiterState.WAITING) {
                        next.state = WaiterState.GRANTED
                        inUse++
                        toWake.add(next)
                    }
                }
            }
            toWake.forEach { waiter ->
                beforeNotifyWaiter?.invoke()
                waiter.signal.complete(Unit)
            }
        }

        suspend fun <T> withPermit(block: suspend () -> T): T {
            acquire()
            return try {
                block()
            } finally {
                release()
            }
        }

        private suspend fun acquire() {
            val waiter =
                synchronized(lock) {
                    if (inUse < limit && waiters.isEmpty()) {
                        inUse++
                        return
                    }
                    Waiter().also { waiters.addLast(it) }
                }
            try {
                waiter.signal.await()
            } catch (e: CancellationException) {
                val mustRelease =
                    synchronized(lock) {
                        when (waiter.state) {
                            WaiterState.WAITING -> {
                                waiter.state = WaiterState.CANCELLED
                                waiters.remove(waiter)
                                false
                            }

                            WaiterState.GRANTED -> {
                                waiter.state = WaiterState.CANCELLED
                                true
                            }

                            WaiterState.CANCELLED -> {
                                false
                            }
                        }
                    }
                if (mustRelease) {
                    release()
                }
                throw e
            }
        }

        private fun release() {
            var nextToWake: Waiter? = null
            synchronized(lock) {
                inUse--
                while (inUse < limit && waiters.isNotEmpty()) {
                    val candidate = waiters.removeFirst()
                    if (candidate.state == WaiterState.WAITING) {
                        candidate.state = WaiterState.GRANTED
                        inUse++
                        nextToWake = candidate
                        break
                    }
                }
            }
            nextToWake?.let { wake ->
                beforeNotifyWaiter?.invoke()
                wake.signal.complete(Unit)
            }
        }
    }

    companion object {
        internal const val MAX_PARALLEL_SOURCES = 20
        internal const val STATUS_EMISSION_QUEUE_CAPACITY = 64

        internal fun effectiveUpdateParallelism(
            sharedLimit: Int,
            updateLimit: Int,
        ): Int = (if (updateLimit > 0) updateLimit else sharedLimit).coerceIn(1, MAX_PARALLEL_SOURCES)
    }
}
