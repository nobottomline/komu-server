package suwayomi.tachidesk.manga.impl.update

import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.json.JavalinJackson3
import io.javalin.json.JsonMapper
import io.javalin.websocket.WsContext
import io.javalin.websocket.WsMessageContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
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
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

object UpdaterSocket : Websocket<UpdateStatus>() {
    private const val MODE_QUERY_PARAM = "mode"
    private const val DELTA_MODE_VALUE = "delta"
    private const val SLOW_CONSUMER_CLOSE_CODE = 1008
    private const val SLOW_CONSUMER_CLOSE_REASON = "Slow update status consumer"
    internal const val CLIENT_QUEUE_CAPACITY = 64
    private val INVALID_COMMAND_MESSAGE =
        """
            |Invalid command.
            |Supported commands are:
            |    - STATUS
            |       sends the current update status
            |
        """.trimMargin()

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
        val sequence: Long

        data class Emission(
            val emission: UpdateStatusEmission,
        ) : ClientEvent {
            override val isProtected: Boolean
                get() = emission.isProtectedTransition

            override val sequence: Long
                get() = emission.status.sequence
        }

        data class StatusSnapshot(
            val emission: UpdateStatusEmission,
        ) : ClientEvent {
            override val isProtected: Boolean
                get() = true

            override val sequence: Long
                get() = emission.status.sequence
        }

        data class TextReply(
            val text: String,
        ) : ClientEvent {
            override val isProtected: Boolean
                get() = true

            override val sequence: Long
                get() = Long.MIN_VALUE
        }
    }

    internal enum class EnqueueResult {
        ENQUEUED,
        CLOSED,
        PROTECTED_OVERFLOW,
    }

    /**
     * Komu: strictly bounded per-client FIFO queue.
     *
     * Overflow may evict only ordinary progress frames; cancellation/terminal
     * transitions (`CANCELLING`, `CANCELLED`, `COMPLETED`, `FAILED`) and
     * captured `STATUS` responses keep their exact order. If all [capacity]
     * slots are occupied by protected events:
     * - an incoming ordinary progress frame is retained in a single
     *   [trailingProgress] slot so the latest state still drains afterward;
     * - an incoming protected event returns [EnqueueResult.PROTECTED_OVERFLOW`
     *   so the lagging client is immediately closed and removed without
     *   growing memory or delaying other clients or `Updater`.
     */
    internal class ClientEventQueue(
        private val capacity: Int = CLIENT_QUEUE_CAPACITY,
    ) {
        private val lock = Any()
        private val items = ArrayDeque<ClientEvent>()
        private var trailingProgress: ClientEvent.Emission? = null
        private val wake = Channel<Unit>(Channel.CONFLATED)
        private var closed = false

        fun enqueue(event: ClientEvent): EnqueueResult {
            val result =
                synchronized(lock) {
                    if (closed) return@synchronized EnqueueResult.CLOSED
                    if (items.size >= capacity) {
                        val evictIdx = items.indexOfFirst { !it.isProtected }
                        if (evictIdx >= 0) {
                            items.removeAt(evictIdx)
                        } else if (!event.isProtected && event is ClientEvent.Emission) {
                            trailingProgress = event
                            return@synchronized EnqueueResult.ENQUEUED
                        } else {
                            return@synchronized EnqueueResult.PROTECTED_OVERFLOW
                        }
                    }
                    items.addLast(event)
                    if (trailingProgress != null && event.sequence >= trailingProgress!!.sequence) {
                        trailingProgress = null
                    }
                    EnqueueResult.ENQUEUED
                }
            if (result == EnqueueResult.ENQUEUED) {
                wake.trySend(Unit)
            }
            return result
        }

        suspend fun dequeue(): ClientEvent? {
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

    private class ClientSession(
        val sessionId: String,
        val ctx: WsContext,
        val mode: ClientMode,
        capacity: Int = CLIENT_QUEUE_CAPACITY,
    ) {
        val queue = ClientEventQueue(capacity)
        private val encoder = if (mode == ClientMode.DELTA) DeltaFrameEncoder() else null
        private val evictionScheduled = AtomicBoolean(false)

        @Volatile
        private var unsubscribe: (() -> Unit)? = null

        @Volatile
        private var senderJob: Job? = null

        fun attachSubscription(unsubscribe: () -> Unit) {
            this.unsubscribe = unsubscribe
        }

        fun markEvicting(): Boolean = evictionScheduled.compareAndSet(false, true)

        fun start(
            scope: CoroutineScope,
            opening: UpdateStatusEmission,
            onSendFailure: () -> Unit,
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

                                is ClientEvent.TextReply -> {
                                    sendFrame(ctx, event.text)
                                }
                            }
                        }
                    } catch (e: CancellationException) {
                        throw e
                    } catch (t: Throwable) {
                        logger.debug(t) { "Stopping update socket sender for session $sessionId" }
                        onSendFailure()
                    }
                }
        }

        fun close(closeTransport: Boolean = false) {
            val unsub = unsubscribe
            unsubscribe = null
            unsub?.invoke()
            queue.close()
            senderJob?.cancel()
            senderJob = null
            if (closeTransport) {
                runCatching {
                    val jettySession: Session? = ctx.session
                    if (jettySession != null && jettySession.isOpen) {
                        jettySession.close(SLOW_CONSUMER_CLOSE_CODE, SLOW_CONSUMER_CLOSE_REASON, Callback.NOOP)
                    }
                }
            }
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
        private val skippedMangaIds = HashSet<Int>()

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
            skippedMangaIds.clear()
            status.mangaStatusMap[JobStatus.SKIPPED]?.forEach { skippedMangaIds.add(it.id) }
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
            val overlapsSkipped =
                skippedMangaIds.isNotEmpty() &&
                    emission.changedJobs.any { it.manga.id in skippedMangaIds }
            val canSendDelta =
                hasSentSnapshot &&
                    !overlapsSkipped &&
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

    // Lock order across classes: lifecycle -> Updater.runLock -> ClientEventQueue.lock.
    private val lifecycle = Any()

    internal fun activeSessionCount(): Int = sessions.size

    internal fun hasActiveSession(sessionId: String): Boolean = sessions.containsKey(sessionId)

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

    private fun enqueueOrEvict(
        session: ClientSession,
        event: ClientEvent,
    ) {
        if (session.queue.enqueue(event) == EnqueueResult.PROTECTED_OVERFLOW) {
            // Immediately stop accepting further events under leaf queue lock,
            // then close and remove outside Updater.runLock to preserve lock order.
            session.queue.close()
            scheduleEviction(session, closeTransport = true)
        }
    }

    private fun scheduleEviction(
        session: ClientSession,
        closeTransport: Boolean,
    ) {
        if (!session.markEvicting()) return
        scope.launch {
            evictSession(session, closeTransport)
        }
    }

    private fun evictSession(
        session: ClientSession,
        closeTransport: Boolean,
    ) {
        val removed =
            synchronized(lifecycle) {
                val isCurrent = sessions[session.sessionId] === session
                if (isCurrent) {
                    sessions.remove(session.sessionId, session)
                    clients.remove(session.sessionId, session.ctx)
                }
                isCurrent
            }
        if (removed) {
            logger.warn { "Closing lagging update socket session ${session.sessionId}" }
            session.close(closeTransport = closeTransport)
        }
    }

    override fun notifyClient(
        ctx: WsContext,
        value: UpdateStatus?,
    ) {
        ctx.send(value ?: updater.statusDeprecated.value)
    }

    override fun handleRequest(ctx: WsMessageContext) {
        val sessionId = ctx.sessionId()
        when (ctx.message()) {
            "STATUS" -> {
                updater.captureStatusForListener { snapshot ->
                    val session = sessions[sessionId]
                    if (session != null) {
                        enqueueOrEvict(session, ClientEvent.StatusSnapshot(snapshot))
                    }
                }
            }

            else -> {
                val session = sessions[sessionId] ?: return
                enqueueOrEvict(session, ClientEvent.TextReply(INVALID_COMMAND_MESSAGE))
            }
        }
    }

    override fun addClient(ctx: WsContext) {
        logger.info { ctx.sessionId() }
        synchronized(lifecycle) {
            val sessionId = ctx.sessionId()
            sessions.remove(sessionId)?.close(closeTransport = false)
            val mode = ClientMode.from(ctx)
            val session = ClientSession(sessionId, ctx, mode)
            clients[sessionId] = ctx
            sessions[sessionId] = session
            val (opening, unsubscribe) =
                updater.subscribeStatusEmissions { emission ->
                    enqueueOrEvict(session, ClientEvent.Emission(emission))
                }
            session.attachSubscription(unsubscribe)
            session.start(scope, opening) {
                scheduleEviction(session, closeTransport = false)
            }
        }
    }

    override fun removeClient(ctx: WsContext) {
        synchronized(lifecycle) {
            val sessionId = ctx.sessionId()
            clients.remove(sessionId)
            sessions.remove(sessionId)?.close(closeTransport = false)
        }
    }
}
