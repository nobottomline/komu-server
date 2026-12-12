package suwayomi.tachidesk.manga.impl.update

import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.json.JavalinJackson3
import io.javalin.json.JsonMapper
import io.javalin.websocket.WsContext
import io.javalin.websocket.WsMessageContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import org.eclipse.jetty.websocket.api.Callback
import org.eclipse.jetty.websocket.api.Session
import suwayomi.tachidesk.manga.model.dataclass.MangaDataClass
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import uy.kohesive.injekt.injectLazy
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

object UpdaterSocket : Websocket<UpdateStatus>() {
    private const val MODE_QUERY_PARAM = "mode"
    private const val DELTA_MODE_VALUE = "delta"
    internal const val CLIENT_QUEUE_CAPACITY = 64

    private enum class ClientMode {
        LEGACY,
        DELTA,
        ;

        companion object {
            fun from(ctx: WsContext): ClientMode =
                if (ctx.queryParam(MODE_QUERY_PARAM) == DELTA_MODE_VALUE) {
                    DELTA
                } else {
                    LEGACY
                }
        }
    }

    internal sealed interface ClientEvent {
        val isProtected: Boolean

        data class Emission(
            val emission: UpdateStatusEmission,
        ) : ClientEvent {
            override val isProtected: Boolean
                get() = emission.isProtectedTransition
        }

        data class StatusSnapshot(
            val emission: UpdateStatusEmission,
        ) : ClientEvent {
            override val isProtected: Boolean
                get() = true
        }
    }

    /**
     * Komu: per-client FIFO queue that may evict only ordinary progress frames
     * on overflow; cancellation/terminal transitions (`CANCELLING`, `CANCELLED`,
     * `COMPLETED`, `FAILED`) and captured `STATUS` responses keep their exact
     * order and apply backpressure outside `Updater.runLock`.
     */
    internal class ClientEventQueue(
        private val capacity: Int = CLIENT_QUEUE_CAPACITY,
    ) {
        private val lock = Any()
        private val items = ArrayDeque<ClientEvent>()
        private val wake = Channel<Unit>(Channel.CONFLATED)
        private var closed = false
        private var protectedSlotWaiter: CompletableDeferred<Unit>? = null

        fun enqueue(event: ClientEvent) {
            val added =
                synchronized(lock) {
                    if (closed) return@synchronized false
                    if (items.size >= capacity) {
                        val evictIdx = items.indexOfFirst { !it.isProtected }
                        if (evictIdx >= 0) {
                            items.removeAt(evictIdx)
                        } else if (!event.isProtected) {
                            return@synchronized false
                        }
                    }
                    items.addLast(event)
                    true
                }
            if (added) {
                wake.trySend(Unit)
            }
        }

        suspend fun awaitProtectedCapacityIfNeeded() {
            while (true) {
                val waiter =
                    synchronized(lock) {
                        if (closed || items.count { it.isProtected } < capacity) {
                            null
                        } else {
                            protectedSlotWaiter ?: CompletableDeferred<Unit>().also { protectedSlotWaiter = it }
                        }
                    } ?: return
                waiter.await()
            }
        }

        suspend fun dequeue(): ClientEvent? {
            while (true) {
                val next =
                    synchronized(lock) {
                        if (items.isNotEmpty()) {
                            items.removeFirst().also {
                                if (items.count { e -> e.isProtected } < capacity) {
                                    protectedSlotWaiter?.complete(Unit)
                                    protectedSlotWaiter = null
                                }
                            }
                        } else if (closed) {
                            return null
                        } else {
                            null
                        }
                    }
                if (next != null) return next
                if (wake.receiveCatching().isClosed) {
                    return synchronized(lock) { items.removeFirstOrNull() }
                }
            }
        }

        fun close() {
            synchronized(lock) {
                closed = true
                items.clear()
                protectedSlotWaiter?.complete(Unit)
                protectedSlotWaiter = null
            }
            wake.close()
        }
    }

    private data class PendingStatusSnapshot(
        val sessionId: String,
        val session: ClientSession,
        val snapshot: UpdateStatusEmission,
    )

    private class ClientSession(
        val ctx: WsContext,
        val mode: ClientMode,
    ) {
        val queue = ClientEventQueue(CLIENT_QUEUE_CAPACITY)
        private val encoder = if (mode == ClientMode.DELTA) DeltaFrameEncoder() else null
        private var senderJob: Job? = null

        fun start(
            scope: CoroutineScope,
            opening: UpdateStatusEmission,
        ) {
            senderJob =
                scope.launch {
                    var lastSentSequence = -1L
                    try {
                        sendSnapshot(opening)
                        lastSentSequence = opening.status.sequence

                        while (true) {
                            val event = queue.dequeue() ?: break
                            when (event) {
                                is ClientEvent.Emission -> {
                                    val seq = event.emission.status.sequence
                                    if (seq <= lastSentSequence) continue
                                    sendEmission(event.emission)
                                    lastSentSequence = seq
                                }

                                is ClientEvent.StatusSnapshot -> {
                                    sendSnapshot(event.emission)
                                    if (event.emission.status.sequence > lastSentSequence) {
                                        lastSentSequence = event.emission.status.sequence
                                    }
                                }
                            }
                        }
                    } catch (e: CancellationException) {
                        throw e
                    } catch (t: Throwable) {
                        logger.debug(t) { "Stopping update socket sender for session ${ctx.sessionId()}" }
                    }
                }
        }

        fun close() {
            queue.close()
            senderJob?.cancel()
            senderJob = null
        }

        private suspend fun sendSnapshot(emission: UpdateStatusEmission) {
            val frame: Any = encoder?.encodeSnapshot(emission) ?: emission.status
            sendFrame(ctx, frame)
        }

        private suspend fun sendEmission(emission: UpdateStatusEmission) {
            val frame: Any = encoder?.encode(emission) ?: emission.status
            sendFrame(ctx, frame)
        }
    }

    internal class DeltaFrameEncoder {
        private var hasSentSnapshot = false
        private var lastSequence = -1L
        private var lastSnapshotEpoch = -1L
        private var lastRunId: String? = null
        private val sentMangaIds = HashSet<Int>()

        fun encodeSnapshot(emission: UpdateStatusEmission): UpdateStatusDeltaFrame {
            val status = emission.status
            val mangaStatuses =
                status.mangaStatusMap.mapValues { (_, mangas) ->
                    mangas.map { it.id }
                }
            val seen = HashSet<Int>()
            val summaries = ArrayList<UpdateMangaSummary>()
            status.mangaStatusMap.values.forEach { mangas ->
                mangas.forEach { manga ->
                    if (seen.add(manga.id)) {
                        summaries.add(manga.toUpdateSummary())
                    }
                }
            }
            sentMangaIds.clear()
            sentMangaIds.addAll(seen)
            hasSentSnapshot = true
            lastSequence = status.sequence
            lastSnapshotEpoch = emission.snapshotEpoch
            lastRunId = status.runId
            return UpdateStatusDeltaFrame(
                frameType = UpdateStatusDeltaFrame.FRAME_SNAPSHOT,
                running = status.running,
                runId = status.runId,
                runState = status.runState,
                sequence = status.sequence,
                serverInstanceId = status.serverInstanceId,
                counts = statusCounts(status),
                mangaStatuses = mangaStatuses,
                mangas = summaries,
            )
        }

        fun encode(emission: UpdateStatusEmission): UpdateStatusDeltaFrame {
            val status = emission.status
            val canSendDelta =
                hasSentSnapshot &&
                    status.sequence == lastSequence + 1L &&
                    emission.snapshotEpoch == lastSnapshotEpoch &&
                    status.runId == lastRunId
            if (!canSendDelta) {
                return encodeSnapshot(emission)
            }

            val mangaStatuses =
                emission.changedJobs
                    .groupBy { it.status }
                    .mapValues { (_, jobs) -> jobs.map { it.manga.id } }
            val newMangas = ArrayList<UpdateMangaSummary>()
            emission.changedJobs.forEach { job ->
                if (sentMangaIds.add(job.manga.id)) {
                    newMangas.add(job.manga.toUpdateSummary())
                }
            }
            lastSequence = status.sequence
            return UpdateStatusDeltaFrame(
                frameType = UpdateStatusDeltaFrame.FRAME_DELTA,
                running = status.running,
                runId = status.runId,
                runState = status.runState,
                sequence = status.sequence,
                serverInstanceId = status.serverInstanceId,
                counts = statusCounts(status),
                mangaStatuses = mangaStatuses,
                mangas = newMangas,
            )
        }

        private fun statusCounts(status: UpdateStatus): Map<JobStatus, Int> =
            JobStatus.entries.associateWith { status.mangaStatusMap[it]?.size ?: 0 }

        private fun MangaDataClass.toUpdateSummary(): UpdateMangaSummary =
            UpdateMangaSummary(
                id = id,
                title = title,
                thumbnailUrl = thumbnailUrl,
                sourceId = sourceId,
            )
    }

    private val logger = KotlinLogging.logger {}
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val updater: IUpdater by injectLazy()
    private val fallbackJsonMapper by lazy { JavalinJackson3() }
    private val sessions = ConcurrentHashMap<String, ClientSession>()
    private var job: Job? = null

    // Komu: a client's arrival or departure and the shared subscription's
    // start or cancellation happen together, so a departing last client
    // never cancels the subscription a new client just relied on.
    private val lifecycle = Any()

    // Orders broadcast emissions and STATUS snapshot captures together so a
    // STATUS response is never sent ahead of earlier in-flight publications.
    private val dispatchLock = Any()
    private var lastBroadcastedSequence = -1L
    private val pendingStatusSnapshots = mutableListOf<PendingStatusSnapshot>()

    private fun resolveJsonMapper(): JsonMapper = runCatching { Injekt.get<JsonMapper>() }.getOrDefault(fallbackJsonMapper)

    internal suspend fun sendTextAwaitingAck(
        session: Session,
        payload: String,
    ) {
        if (!session.isOpen) {
            throw IOException("WebSocket session is closed")
        }
        suspendCancellableCoroutine<Unit> { cont ->
            val callback =
                object : Callback {
                    override fun succeed() {
                        if (cont.isActive) cont.resume(Unit)
                    }

                    override fun fail(x: Throwable) {
                        if (cont.isActive) cont.resumeWithException(x)
                    }
                }
            try {
                session.sendText(payload, callback)
            } catch (t: Throwable) {
                if (cont.isActive) cont.resumeWithException(t)
            }
        }
    }

    private suspend fun sendFrame(
        ctx: WsContext,
        frame: Any,
    ) {
        val jettySession = runCatching { ctx.session }.getOrNull()
        if (jettySession != null) {
            val payload =
                if (frame is String) {
                    frame
                } else {
                    resolveJsonMapper().toJsonString(frame, frame.javaClass)
                }
            sendTextAwaitingAck(jettySession, payload)
        } else {
            ctx.send(frame)
        }
    }

    override fun notifyClient(
        ctx: WsContext,
        value: UpdateStatus?,
    ) {
        ctx.send(value ?: updater.statusDeprecated.value)
    }

    override fun handleRequest(ctx: WsMessageContext) {
        when (ctx.message()) {
            "STATUS" -> {
                val handled =
                    synchronized(dispatchLock) {
                        val sessionId = ctx.sessionId()
                        val session = sessions[sessionId] ?: return@synchronized false
                        val snapshot = updater.currentStatusEmission()
                        if (snapshot.status.sequence <= lastBroadcastedSequence) {
                            session.queue.enqueue(ClientEvent.StatusSnapshot(snapshot))
                        } else {
                            pendingStatusSnapshots.add(PendingStatusSnapshot(sessionId, session, snapshot))
                        }
                        true
                    }
                if (!handled) {
                    val snapshot = updater.currentStatusEmission()
                    if (ClientMode.from(ctx) == ClientMode.DELTA) {
                        ctx.send(DeltaFrameEncoder().encodeSnapshot(snapshot))
                    } else {
                        notifyClient(ctx, snapshot.status)
                    }
                }
            }

            else -> {
                ctx.send(
                    """
                        |Invalid command.
                        |Supported commands are:
                        |    - STATUS
                        |       sends the current update status
                        |
                    """.trimMargin(),
                )
            }
        }
    }

    override fun addClient(ctx: WsContext) {
        logger.info { ctx.sessionId() }
        synchronized(lifecycle) {
            val sessionId = ctx.sessionId()
            val mode = ClientMode.from(ctx)
            val session = ClientSession(ctx, mode)
            val opening =
                synchronized(dispatchLock) {
                    sessions.remove(sessionId)?.close()
                    pendingStatusSnapshots.removeIf { it.sessionId == sessionId }
                    clients[sessionId] = ctx
                    sessions[sessionId] = session
                    if (job?.isActive != true) {
                        lastBroadcastedSequence = -1L
                        job = start()
                    }
                    updater.currentStatusEmission()
                }
            session.start(scope, opening)
        }
    }

    override fun removeClient(ctx: WsContext) {
        synchronized(lifecycle) {
            val sessionId = ctx.sessionId()
            synchronized(dispatchLock) {
                clients.remove(sessionId)
                sessions.remove(sessionId)?.close()
                pendingStatusSnapshots.removeIf { it.sessionId == sessionId }
                if (sessions.isEmpty()) {
                    job?.cancel()
                    job = null
                    lastBroadcastedSequence = -1L
                    pendingStatusSnapshots.clear()
                }
            }
        }
    }

    fun start(): Job =
        updater.statusEmissions
            .onEach { emission ->
                val (deliveredSessions, deliveredStatuses) =
                    synchronized(dispatchLock) {
                        val seq = emission.status.sequence
                        val currentSessions = sessions.values.toList()
                        currentSessions.forEach { session ->
                            session.queue.enqueue(ClientEvent.Emission(emission))
                        }
                        if (seq > lastBroadcastedSequence) {
                            lastBroadcastedSequence = seq
                        }
                        val readyStatuses = mutableListOf<PendingStatusSnapshot>()
                        val iterator = pendingStatusSnapshots.iterator()
                        while (iterator.hasNext()) {
                            val pending = iterator.next()
                            if (pending.snapshot.status.sequence <= lastBroadcastedSequence) {
                                iterator.remove()
                                if (sessions[pending.sessionId] === pending.session) {
                                    val snapshotToDeliver =
                                        if (pending.snapshot.status.sequence < seq) emission else pending.snapshot
                                    pending.session.queue.enqueue(ClientEvent.StatusSnapshot(snapshotToDeliver))
                                    readyStatuses.add(pending)
                                }
                            }
                        }
                        currentSessions to readyStatuses
                    }
                if (emission.isProtectedTransition) {
                    deliveredSessions.forEach { it.queue.awaitProtectedCapacityIfNeeded() }
                }
                deliveredStatuses.forEach { it.session.queue.awaitProtectedCapacityIfNeeded() }
            }.launchIn(scope)
}
