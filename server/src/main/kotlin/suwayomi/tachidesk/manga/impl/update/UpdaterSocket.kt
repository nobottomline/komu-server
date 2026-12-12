package suwayomi.tachidesk.manga.impl.update

import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.websocket.WsContext
import io.javalin.websocket.WsMessageContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.launch
import suwayomi.tachidesk.manga.model.dataclass.MangaDataClass
import uy.kohesive.injekt.injectLazy
import java.util.concurrent.ConcurrentHashMap

object UpdaterSocket : Websocket<UpdateStatus>() {
    private const val MODE_QUERY_PARAM = "mode"
    private const val DELTA_MODE_VALUE = "delta"
    private const val CLIENT_QUEUE_CAPACITY = 64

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

    private sealed interface ClientEvent {
        data class Emission(
            val emission: UpdateStatusEmission,
        ) : ClientEvent

        data object StatusRequest : ClientEvent
    }

    private class ClientSession(
        val ctx: WsContext,
        val mode: ClientMode,
    ) {
        val events = Channel<ClientEvent>(capacity = CLIENT_QUEUE_CAPACITY, onBufferOverflow = BufferOverflow.DROP_OLDEST)
        private val encoder = if (mode == ClientMode.DELTA) DeltaFrameEncoder() else null
        private var senderJob: Job? = null

        fun start(
            scope: CoroutineScope,
            opening: UpdateStatusEmission,
            readCurrentEmission: () -> UpdateStatusEmission,
        ) {
            senderJob =
                scope.launch {
                    var lastSentSequence = -1L
                    try {
                        sendSnapshot(opening)
                        lastSentSequence = opening.status.sequence

                        for (event in events) {
                            when (event) {
                                is ClientEvent.Emission -> {
                                    val seq = event.emission.status.sequence
                                    if (seq <= lastSentSequence) continue
                                    sendEmission(event.emission)
                                    lastSentSequence = seq
                                }

                                ClientEvent.StatusRequest -> {
                                    val current = readCurrentEmission()
                                    sendSnapshot(current)
                                    if (current.status.sequence > lastSentSequence) {
                                        lastSentSequence = current.status.sequence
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

        fun enqueue(event: ClientEvent) {
            events.trySend(event)
        }

        fun close() {
            events.close()
            senderJob?.cancel()
            senderJob = null
        }

        private fun sendSnapshot(emission: UpdateStatusEmission) {
            val frame: Any = encoder?.encodeSnapshot(emission) ?: emission.status
            ctx.send(frame)
        }

        private fun sendEmission(emission: UpdateStatusEmission) {
            val frame: Any = encoder?.encode(emission) ?: emission.status
            ctx.send(frame)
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
    private val sessions = ConcurrentHashMap<String, ClientSession>()
    private var job: Job? = null

    override fun notifyClient(
        ctx: WsContext,
        value: UpdateStatus?,
    ) {
        ctx.send(value ?: updater.statusDeprecated.value)
    }

    override fun handleRequest(ctx: WsMessageContext) {
        when (ctx.message()) {
            "STATUS" -> {
                val session = sessions[ctx.sessionId()]
                if (session != null) {
                    session.enqueue(ClientEvent.StatusRequest)
                } else if (ClientMode.from(ctx) == ClientMode.DELTA) {
                    ctx.send(DeltaFrameEncoder().encodeSnapshot(updater.currentStatusEmission()))
                } else {
                    notifyClient(ctx, updater.statusDeprecated.value)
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

    // Komu: a client's arrival or departure and the shared subscription's
    // start or cancellation happen together, so a departing last client
    // never cancels the subscription a new client just relied on.
    private val lifecycle = Any()

    override fun addClient(ctx: WsContext) {
        logger.info { ctx.sessionId() }
        synchronized(lifecycle) {
            sessions.remove(ctx.sessionId())?.close()
            val mode = ClientMode.from(ctx)
            val session = ClientSession(ctx, mode)
            clients[ctx.sessionId()] = ctx
            sessions[ctx.sessionId()] = session
            if (job?.isActive != true) {
                job = start()
            }
            val opening = updater.currentStatusEmission()
            session.start(scope, opening) { updater.currentStatusEmission() }
        }
    }

    override fun removeClient(ctx: WsContext) {
        synchronized(lifecycle) {
            clients.remove(ctx.sessionId())
            sessions.remove(ctx.sessionId())?.close()
            if (sessions.isEmpty()) {
                job?.cancel()
                job = null
            }
        }
    }

    fun start(): Job =
        updater.statusEmissions
            .onEach { emission ->
                sessions.values.forEach { session ->
                    session.enqueue(ClientEvent.Emission(emission))
                }
            }.launchIn(scope)
}
