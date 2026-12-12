package suwayomi.tachidesk.manga.impl.update

import eu.kanade.tachiyomi.source.model.SChapter
import eu.kanade.tachiyomi.source.model.SManga
import eu.kanade.tachiyomi.source.model.SMangaUpdate
import io.javalin.json.JavalinJackson3
import io.javalin.websocket.WsContext
import io.javalin.websocket.WsMessageContext
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.eclipse.jetty.websocket.api.Callback
import org.eclipse.jetty.websocket.api.Session
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.Category
import suwayomi.tachidesk.manga.impl.CategoryManga
import suwayomi.tachidesk.manga.impl.util.source.GetSource
import suwayomi.tachidesk.manga.model.dataclass.CategoryDataClass
import suwayomi.tachidesk.manga.model.table.CategoryMangaTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import suwayomi.tachidesk.test.createLibraryManga
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.io.IOException
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * Komu: opt-in `?mode=delta` update status frames stay equivalent to full
 * [UpdateStatus] snapshots, preserve opening-snapshot FIFO order, never drop
 * `CANCELLING`/`CANCELLED`, and keep legacy clients unchanged.
 */
class UpdaterDeltaSocketTest : ApplicationTest() {
    private val categories = mutableListOf<Int>()
    private val sources = mutableListOf<Long>()
    private val connected = mutableListOf<WsContext>()
    private val releases = mutableListOf<CompletableDeferred<Unit>>()

    @AfterEach
    fun cleanup() {
        releases.forEach { it.complete(Unit) }
        connected.forEach { UpdaterSocket.removeClient(it) }
        connected.clear()
        val updater = Injekt.get<IUpdater>() as Updater
        updater.reset()
        sources.forEach { GetSource.unregisterSource(it) }
        sources.clear()
        categories.forEach { Category.removeCategory(it) }
        categories.clear()
        clearTables(CategoryMangaTable, ChapterTable, MangaTable)
    }

    private fun waitFor(
        timeoutMillis: Long = 15_000,
        condition: () -> Boolean,
    ) {
        val deadline = System.currentTimeMillis() + timeoutMillis
        while (!condition()) {
            check(System.currentTimeMillis() < deadline) { "timed out waiting for condition" }
            Thread.sleep(10)
        }
    }

    private fun client(
        id: String,
        mode: String? = null,
    ): Pair<WsContext, MutableList<Any?>> {
        val sent = CopyOnWriteArrayList<Any?>()
        val ctx = mockk<WsContext>(relaxed = true)
        every { ctx.sessionId() } returns id
        every { ctx.queryParam("mode") } returns mode
        every { ctx.send(any<Any>()) } answers { sent.add(firstArg()) }
        connected += ctx
        return ctx to sent
    }

    private fun statusMessage(
        id: String,
        mode: String? = null,
    ): WsMessageContext {
        val ctx = mockk<WsMessageContext>(relaxed = true)
        every { ctx.sessionId() } returns id
        every { ctx.queryParam("mode") } returns mode
        every { ctx.message() } returns "STATUS"
        return ctx
    }

    private fun register(source: eu.kanade.tachiyomi.source.Source): Long {
        GetSource.registerSource(source.id to source)
        sources += source.id
        return source.id
    }

    private fun category(
        sourceId: Long,
        vararg titles: String,
    ): List<CategoryDataClass> {
        val id = Category.createCategory("Delta socket fixture ${categories.size}")
        categories += id
        titles.forEach { title ->
            val manga = createLibraryManga(title)
            transaction { MangaTable.update({ MangaTable.id eq manga }) { it[sourceReference] = sourceId } }
            CategoryManga.addMangaToCategory(manga, id)
        }
        return listOf(assertNotNull(Category.getCategoryById(id)))
    }

    private class DeltaAccumulator {
        var running: Boolean = false
        var runId: String? = null
        var runState: UpdateRunState? = null
        var sequence: Long = -1L
        var serverInstanceId: String? = null
        var counts: Map<JobStatus, Int> = emptyMap()
        val statusByMangaId = mutableMapOf<Int, JobStatus>()
        val mangasById = mutableMapOf<Int, UpdateMangaSummary>()

        fun apply(frame: UpdateStatusDeltaFrame) {
            running = frame.running
            runId = frame.runId
            runState = frame.runState
            sequence = frame.sequence
            serverInstanceId = frame.serverInstanceId
            counts = frame.counts
            if (frame.frameType == UpdateStatusDeltaFrame.FRAME_SNAPSHOT) {
                statusByMangaId.clear()
                mangasById.clear()
            }
            frame.mangas.forEach { mangasById[it.id] = it }
            frame.mangaStatuses.forEach { (status, ids) ->
                ids.forEach { id -> statusByMangaId[id] = status }
            }
        }

        fun idsByStatus(): Map<JobStatus, Set<Int>> =
            statusByMangaId.entries
                .groupBy({ it.value }, { it.key })
                .mapValues { it.value.toSet() }
    }

    private fun oneChapter(): List<SChapter> =
        listOf(
            SChapter.create().apply {
                url = "/chapter/1"
                name = "Chapter 1"
            },
        )

    private fun fastSource(id: Long) =
        object : UpdateOnlySource() {
            override val id: Long = id
            override val name: String = "FastSource-$id"

            override suspend fun getMangaUpdate(
                manga: SManga,
                chapters: List<SChapter>,
                fetchDetails: Boolean,
                fetchChapters: Boolean,
            ): SMangaUpdate = SMangaUpdate(manga, oneChapter())
        }

    private fun gatedSource(
        id: Long,
        entered: CompletableDeferred<Unit>,
        release: CompletableDeferred<Unit>,
    ) = object : UpdateOnlySource() {
        override val id: Long = id
        override val name: String = "GatedSource-$id"

        override suspend fun getMangaUpdate(
            manga: SManga,
            chapters: List<SChapter>,
            fetchDetails: Boolean,
            fetchChapters: Boolean,
        ): SMangaUpdate {
            entered.complete(Unit)
            release.await()
            return SMangaUpdate(manga, oneChapter())
        }
    }

    @Test
    fun `legacy and delta clients stay equivalent while delta frames remain compact`() {
        val updater = Injekt.get<IUpdater>() as Updater
        val sourceId = register(fastSource(81_001L))
        val cats = category(sourceId, "Delta Alpha", "Delta Beta", "Delta Gamma")

        val (legacyCtx, legacyFrames) = client("legacy-1", mode = null)
        val (deltaCtx, deltaFrames) = client("delta-1", mode = "delta")
        UpdaterSocket.addClient(legacyCtx)
        UpdaterSocket.addClient(deltaCtx)
        waitFor { legacyFrames.isNotEmpty() && deltaFrames.isNotEmpty() }

        assertIs<UpdateStatus>(legacyFrames.first())
        val openingDelta = assertIs<UpdateStatusDeltaFrame>(deltaFrames.first())
        assertEquals(UpdateStatusDeltaFrame.FRAME_SNAPSHOT, openingDelta.frameType)

        val runId = updater.startLibraryUpdate(cats, clear = true, forceAll = true)

        waitFor {
            deltaFrames
                .filterIsInstance<UpdateStatusDeltaFrame>()
                .any { it.runId == runId && it.runState == UpdateRunState.COMPLETED }
        }
        waitFor {
            legacyFrames
                .filterIsInstance<UpdateStatus>()
                .any { it.runId == runId && it.runState == UpdateRunState.COMPLETED }
        }

        val typedDeltaFrames = deltaFrames.filterIsInstance<UpdateStatusDeltaFrame>()
        assertEquals(deltaFrames.size, typedDeltaFrames.size)
        val sequences = typedDeltaFrames.map { it.sequence }
        assertEquals(sequences.sorted().distinct(), sequences, "delta sequences must be strictly increasing")

        val accumulator = DeltaAccumulator()
        typedDeltaFrames.forEach { accumulator.apply(it) }

        val finalStatus = updater.statusDeprecated.value
        assertEquals(finalStatus.running, accumulator.running)
        assertEquals(finalStatus.runId, accumulator.runId)
        assertEquals(finalStatus.runState, accumulator.runState)
        assertEquals(finalStatus.sequence, accumulator.sequence)
        assertEquals(finalStatus.serverInstanceId, accumulator.serverInstanceId)

        val expectedIds =
            finalStatus.mangaStatusMap
                .filterValues { it.isNotEmpty() }
                .mapValues { (_, list) -> list.map { it.id }.toSet() }
        assertEquals(expectedIds, accumulator.idsByStatus())
        assertEquals(3, accumulator.counts[JobStatus.COMPLETE])
        assertEquals(3, accumulator.mangasById.size)

        // At least one compact delta frame must be emitted during/after the run with no repeated manga metadata.
        val compactDeltas = typedDeltaFrames.filter { it.frameType == UpdateStatusDeltaFrame.FRAME_DELTA }
        assertTrue(compactDeltas.isNotEmpty(), "expected compact delta frames during run")
        assertTrue(
            compactDeltas.all { it.mangas.isEmpty() },
            "delta frames for titles already sent in the run snapshot must omit repeated metadata",
        )
    }

    @Test
    fun `reconnecting mid-run and STATUS request send full snapshot frames`() {
        val updater = Injekt.get<IUpdater>() as Updater
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>().also { releases += it }
        val sourceId = register(gatedSource(81_002L, entered, release))
        val cats = category(sourceId, "Reconnect One", "Reconnect Two")

        val runId = updater.startLibraryUpdate(cats, clear = true, forceAll = true)
        runBlocking { withTimeout(10_000) { entered.await() } }
        runBlocking { updater.updateStatus(immediate = true) }

        // Connect a brand-new delta client mid-run (simulates reconnect).
        val (reconnectedCtx, reconnectedFrames) = client("delta-reconnect", mode = "delta")
        UpdaterSocket.addClient(reconnectedCtx)
        waitFor { reconnectedFrames.isNotEmpty() }

        val reconnectSnapshot = assertIs<UpdateStatusDeltaFrame>(reconnectedFrames.first())
        assertEquals(UpdateStatusDeltaFrame.FRAME_SNAPSHOT, reconnectSnapshot.frameType)
        assertEquals(runId, reconnectSnapshot.runId)
        assertEquals(2, reconnectSnapshot.mangas.size)

        // Explicit STATUS command also returns a full snapshot through the client's FIFO queue.
        val beforeStatus = reconnectedFrames.size
        UpdaterSocket.handleRequest(statusMessage("delta-reconnect", mode = "delta"))
        waitFor { reconnectedFrames.size > beforeStatus }
        val statusSnapshot = assertIs<UpdateStatusDeltaFrame>(reconnectedFrames[beforeStatus])
        assertEquals(UpdateStatusDeltaFrame.FRAME_SNAPSHOT, statusSnapshot.frameType)
        assertEquals(2, statusSnapshot.mangas.size)

        release.complete(Unit)
        waitFor {
            reconnectedFrames
                .filterIsInstance<UpdateStatusDeltaFrame>()
                .any { it.runId == runId && it.runState == UpdateRunState.COMPLETED }
        }

        // Mid-run completion produces compact delta frames carrying changed IDs and no repeated summaries.
        val postStatusFrames = reconnectedFrames.drop(beforeStatus + 1).filterIsInstance<UpdateStatusDeltaFrame>()
        assertTrue(
            postStatusFrames.any {
                it.frameType == UpdateStatusDeltaFrame.FRAME_DELTA &&
                    it.mangaStatuses[JobStatus.COMPLETE]?.isNotEmpty() == true
            },
        )
        assertTrue(
            postStatusFrames
                .filter { it.frameType == UpdateStatusDeltaFrame.FRAME_DELTA }
                .all { it.mangas.isEmpty() },
        )
    }

    @Test
    fun `CANCELLING and CANCELLED transitions are delivered in order to delta clients`() {
        val updater = Injekt.get<IUpdater>() as Updater
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>().also { releases += it }
        val sourceId = register(gatedSource(81_003L, entered, release))
        val cats = category(sourceId, "Stop Delta A", "Stop Delta B")

        val (deltaCtx, deltaFrames) = client("delta-stop", mode = "delta")
        UpdaterSocket.addClient(deltaCtx)
        waitFor { deltaFrames.isNotEmpty() }

        val runId = updater.startLibraryUpdate(cats, clear = true, forceAll = true)
        runBlocking { withTimeout(10_000) { entered.await() } }

        val stopped = updater.stopLibraryUpdate(runId)
        assertEquals(UpdateRunState.CANCELLING, stopped.runState)

        waitFor {
            deltaFrames
                .filterIsInstance<UpdateStatusDeltaFrame>()
                .any { it.runId == runId && it.runState == UpdateRunState.CANCELLED }
        }

        val runFrames = deltaFrames.filterIsInstance<UpdateStatusDeltaFrame>().filter { it.runId == runId }
        val cancellingIdx = runFrames.indexOfFirst { it.runState == UpdateRunState.CANCELLING }
        val cancelledIdx = runFrames.indexOfFirst { it.runState == UpdateRunState.CANCELLED }
        assertTrue(cancellingIdx >= 0, "CANCELLING must be delivered")
        assertTrue(cancelledIdx > cancellingIdx, "CANCELLED must follow CANCELLING")
        assertTrue(runFrames[cancellingIdx].running)
        assertFalse(runFrames[cancelledIdx].running)
        assertEquals(UpdateStatusDeltaFrame.FRAME_DELTA, runFrames[cancelledIdx].frameType)
    }

    @Test
    fun `delta encoder falls back to snapshot after a sequence gap and serializes cleanly with Jackson`() {
        val encoder = UpdaterSocket.DeltaFrameEncoder()
        val s1 =
            UpdateStatus(
                running = true,
                runId = "run-gap",
                runState = UpdateRunState.RUNNING,
                sequence = 10,
                serverInstanceId = "inst-1",
            )
        val snap = encoder.encodeSnapshot(UpdateStatusEmission(s1, emptyList(), snapshotEpoch = 1))
        assertEquals(UpdateStatusDeltaFrame.FRAME_SNAPSHOT, snap.frameType)

        // Consecutive sequence + same epoch/run -> delta
        val s2 = s1.copy(sequence = 11)
        val delta = encoder.encode(UpdateStatusEmission(s2, emptyList(), snapshotEpoch = 1))
        assertEquals(UpdateStatusDeltaFrame.FRAME_DELTA, delta.frameType)

        // Gap in sequence (11 -> 15) -> automatic full snapshot resync
        val s5 = s1.copy(sequence = 15, running = false, runState = UpdateRunState.CANCELLED)
        val resync = encoder.encode(UpdateStatusEmission(s5, emptyList(), snapshotEpoch = 1))
        assertEquals(UpdateStatusDeltaFrame.FRAME_SNAPSHOT, resync.frameType)
        assertEquals(UpdateRunState.CANCELLED, resync.runState)

        val json = JavalinJackson3().toJsonString(resync, UpdateStatusDeltaFrame::class.java)
        assertTrue(json.contains("\"frameType\":\"snapshot\""))
        assertTrue(json.contains("\"runState\":\"CANCELLED\""))
        assertTrue(json.contains("\"sequence\":15"))
    }

    @Test
    fun `delayed sender with queued STATUS still delivers CANCELLING and CANCELLED for legacy and delta`() {
        val updater = Injekt.get<IUpdater>() as Updater
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>().also { releases += it }
        val sourceId = register(gatedSource(81_004L, entered, release))
        val cats = category(sourceId, "Delayed Status A", "Delayed Status B")

        val gateRelease = CountDownLatch(1)
        val blockedCount = CountDownLatch(2)

        fun delayedClient(
            id: String,
            mode: String?,
        ): Pair<WsContext, MutableList<Any?>> {
            val sent = CopyOnWriteArrayList<Any?>()
            val ctx = mockk<WsContext>(relaxed = true)
            every { ctx.sessionId() } returns id
            every { ctx.queryParam("mode") } returns mode
            every { ctx.send(any<Any>()) } answers {
                val frame = firstArg<Any>()
                sent.add(frame)
                val isRunRunning =
                    (frame as? UpdateStatus)?.runState == UpdateRunState.RUNNING ||
                        (frame as? UpdateStatusDeltaFrame)?.runState == UpdateRunState.RUNNING
                if (isRunRunning && sent.count {
                        (it as? UpdateStatus)?.runState == UpdateRunState.RUNNING ||
                            (it as? UpdateStatusDeltaFrame)?.runState == UpdateRunState.RUNNING
                    } == 1
                ) {
                    blockedCount.countDown()
                    gateRelease.await(10, TimeUnit.SECONDS)
                }
            }
            connected += ctx
            return ctx to sent
        }

        val (legacyCtx, legacyFrames) = delayedClient("delayed-legacy", mode = null)
        val (deltaCtx, deltaFrames) = delayedClient("delayed-delta", mode = "delta")
        UpdaterSocket.addClient(legacyCtx)
        UpdaterSocket.addClient(deltaCtx)
        waitFor { legacyFrames.isNotEmpty() && deltaFrames.isNotEmpty() }

        val runId = updater.startLibraryUpdate(cats, clear = true, forceAll = true)
        runBlocking { withTimeout(10_000) { entered.await() } }
        runBlocking { updater.updateStatus(immediate = true) }
        assertTrue(blockedCount.await(10, TimeUnit.SECONDS), "both senders should pause after first RUNNING frame")

        // Enqueue STATUS while senders are blocked, then stop the run and wait for CANCELLED.
        UpdaterSocket.handleRequest(statusMessage("delayed-legacy", mode = null))
        UpdaterSocket.handleRequest(statusMessage("delayed-delta", mode = "delta"))
        updater.stopLibraryUpdate(runId)
        waitFor { updater.statusDeprecated.value.runId == runId && updater.statusDeprecated.value.runState == UpdateRunState.CANCELLED }

        gateRelease.countDown()

        waitFor {
            legacyFrames.filterIsInstance<UpdateStatus>().any { it.runId == runId && it.runState == UpdateRunState.CANCELLED } &&
                deltaFrames.filterIsInstance<UpdateStatusDeltaFrame>().any { it.runId == runId && it.runState == UpdateRunState.CANCELLED }
        }

        val legacyRunStates = legacyFrames.filterIsInstance<UpdateStatus>().filter { it.runId == runId }.map { it.runState }
        assertTrue(UpdateRunState.CANCELLING in legacyRunStates, "legacy client must not skip CANCELLING: $legacyRunStates")
        assertTrue(
            legacyRunStates.indexOf(UpdateRunState.CANCELLING) < legacyRunStates.indexOf(UpdateRunState.CANCELLED),
            "legacy CANCELLING must precede CANCELLED: $legacyRunStates",
        )

        val deltaRunFrames = deltaFrames.filterIsInstance<UpdateStatusDeltaFrame>().filter { it.runId == runId }
        val deltaRunStates = deltaRunFrames.map { it.runState }
        assertTrue(UpdateRunState.CANCELLING in deltaRunStates, "delta client must not skip CANCELLING: $deltaRunStates")
        assertTrue(
            deltaRunStates.indexOf(UpdateRunState.CANCELLING) < deltaRunStates.indexOf(UpdateRunState.CANCELLED),
            "delta CANCELLING must precede CANCELLED: $deltaRunStates",
        )
        val deltaSequences = deltaRunFrames.map { it.sequence }
        assertEquals(deltaSequences.sorted(), deltaSequences, "delta sequences must remain non-decreasing: $deltaSequences")
    }

    @Test
    fun `client event queue evicts only progress frames and preserves CANCELLING, CANCELLED, and STATUS`() =
        runBlocking {
            val queue = UpdaterSocket.ClientEventQueue(capacity = 8)

            fun emission(
                seq: Long,
                state: UpdateRunState,
            ) = UpdateStatusEmission(
                status = UpdateStatus(running = !state.isTerminal, runId = "r1", runState = state, sequence = seq),
                changedJobs = emptyList(),
                snapshotEpoch = 1L,
            )

            queue.enqueue(UpdaterSocket.ClientEvent.Emission(emission(1, UpdateRunState.CANCELLING)))
            queue.enqueue(UpdaterSocket.ClientEvent.StatusSnapshot(emission(1, UpdateRunState.CANCELLING)))
            for (seq in 2L..30L) {
                queue.enqueue(UpdaterSocket.ClientEvent.Emission(emission(seq, UpdateRunState.RUNNING)))
            }
            queue.enqueue(UpdaterSocket.ClientEvent.Emission(emission(31, UpdateRunState.CANCELLED)))

            val drained = mutableListOf<UpdaterSocket.ClientEvent>()
            repeat(8) {
                drained += assertNotNull(queue.dequeue())
            }
            queue.close()

            assertEquals(
                UpdateRunState.CANCELLING,
                (drained[0] as UpdaterSocket.ClientEvent.Emission).emission.status.runState,
            )
            assertIs<UpdaterSocket.ClientEvent.StatusSnapshot>(drained[1])
            assertEquals(
                UpdateRunState.CANCELLED,
                (drained.last() as UpdaterSocket.ClientEvent.Emission).emission.status.runState,
            )
        }

    @Test
    fun `updater forwarder overflow preserves CANCELLING and CANCELLED transitions`() =
        runBlocking {
            val updater = Updater()
            val forwardPaused = CompletableDeferred<Unit>()
            val resumeForward = CompletableDeferred<Unit>()
            updater.beforeStatusEmissionForward = { emission ->
                if (emission.status.runState == UpdateRunState.CANCELLING) {
                    forwardPaused.complete(Unit)
                    resumeForward.await()
                }
            }

            val received = CopyOnWriteArrayList<UpdateStatusEmission>()
            val collectorScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
            val collectorJob = updater.statusEmissions.onEach { received.add(it) }.launchIn(collectorScope)
            try {
                waitFor { received.isNotEmpty() }
                val entered = CompletableDeferred<Unit>()
                val release = CompletableDeferred<Unit>().also { releases += it }
                val sourceId = register(gatedSource(81_005L, entered, release))
                val cats = category(sourceId, "Forward Overflow")

                val runId = updater.startLibraryUpdate(cats, clear = true, forceAll = true)
                withTimeout(10_000) { entered.await() }
                updater.stopLibraryUpdate(runId)

                withTimeout(10_000) { forwardPaused.await() }
                // Wait for CANCELLED to be queued behind paused CANCELLING, then flood >64 progress frames.
                waitFor { updater.statusDeprecated.value.runState == UpdateRunState.CANCELLED }
                repeat(Updater.STATUS_EMISSION_QUEUE_CAPACITY + 16) {
                    updater.updateStatus(immediate = true)
                }
                resumeForward.complete(Unit)

                waitFor { received.any { it.status.runId == runId && it.status.runState == UpdateRunState.CANCELLED } }
                val states = received.filter { it.status.runId == runId }.map { it.status.runState }
                assertTrue(UpdateRunState.CANCELLING in states)
                assertTrue(UpdateRunState.CANCELLED in states)
                assertTrue(states.indexOf(UpdateRunState.CANCELLING) < states.indexOf(UpdateRunState.CANCELLED))
            } finally {
                resumeForward.complete(Unit)
                collectorJob.cancel()
                collectorScope.cancel()
            }
        }

    @Test
    fun `sendTextAwaitingAck suspends until Jetty write callback completes or fails`() =
        runBlocking {
            val capturedCallback = AtomicReference<Callback>()
            val session = mockk<Session>()
            every { session.isOpen } returns true
            every { session.sendText(any(), any()) } answers {
                capturedCallback.set(secondArg())
            }

            val writeJob = async { UpdaterSocket.sendTextAwaitingAck(session, """{"ok":true}""") }
            waitFor { capturedCallback.get() != null }
            assertFalse(writeJob.isCompleted, "sender must wait for Jetty write callback before advancing")
            capturedCallback.get().succeed()
            withTimeout(5_000) { writeJob.await() }

            val failCallback = AtomicReference<Callback>()
            every { session.sendText(any(), any()) } answers {
                failCallback.set(secondArg())
            }
            val failedWrite = async { UpdaterSocket.sendTextAwaitingAck(session, """{"ok":false}""") }
            waitFor { failCallback.get() != null }
            failCallback.get().fail(IOException("broken pipe"))
            assertFailsWith<IOException> { withTimeout(5_000) { failedWrite.await() } }
        }

    @Test
    fun `stalled client overflowing protected STATUS cap is evicted without blocking healthy sibling`() {
        val updater = Injekt.get<IUpdater>() as Updater
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>().also { releases += it }
        val sourceId = register(gatedSource(81_006L, entered, release))
        val cats = category(sourceId, "Slow Evict Title")

        val unblockSlow = CountDownLatch(1)
        val slowPaused = CountDownLatch(1)
        val slowCtx = mockk<WsContext>(relaxed = true)
        every { slowCtx.sessionId() } returns "slow-evict"
        every { slowCtx.queryParam("mode") } returns "delta"
        every { slowCtx.send(any<Any>()) } answers {
            slowPaused.countDown()
            unblockSlow.await(10, TimeUnit.SECONDS)
        }
        connected += slowCtx

        val (healthyCtx, healthyFrames) = client("healthy-sibling", mode = "delta")

        UpdaterSocket.addClient(slowCtx)
        UpdaterSocket.addClient(healthyCtx)
        assertTrue(slowPaused.await(10, TimeUnit.SECONDS))
        waitFor { healthyFrames.isNotEmpty() }

        // Flood 65 STATUS commands on the stalled client -> exceeds strict cap (64) and evicts ONLY the stalled client.
        repeat(UpdaterSocket.CLIENT_QUEUE_CAPACITY + 1) {
            UpdaterSocket.handleRequest(statusMessage("slow-evict", mode = "delta"))
        }
        waitFor { !UpdaterSocket.hasActiveSession("slow-evict") }
        assertTrue(UpdaterSocket.hasActiveSession("healthy-sibling"))

        // While the evicted client's transport was blocked, the healthy sibling still receives CANCELLING -> CANCELLED.
        val runId = updater.startLibraryUpdate(cats, clear = true, forceAll = true)
        runBlocking { withTimeout(10_000) { entered.await() } }
        updater.stopLibraryUpdate(runId)
        waitFor {
            healthyFrames
                .filterIsInstance<UpdateStatusDeltaFrame>()
                .any { it.runId == runId && it.runState == UpdateRunState.CANCELLED }
        }
        val healthyStates = healthyFrames.filterIsInstance<UpdateStatusDeltaFrame>().filter { it.runId == runId }.map { it.runState }
        assertTrue(UpdateRunState.CANCELLING in healthyStates)
        assertTrue(UpdateRunState.CANCELLED in healthyStates)
        unblockSlow.countDown()
    }

    @Test
    fun `client queue full of protected events retains latest trailing progress and signals overflow on next protected event`() =
        runBlocking {
            val queue = UpdaterSocket.ClientEventQueue(capacity = 4)

            fun emission(
                seq: Long,
                state: UpdateRunState,
                protected: Boolean,
            ) = UpdateStatusEmission(
                status = UpdateStatus(running = !state.isTerminal, runId = "r-cap", runState = state, sequence = seq),
                changedJobs = emptyList(),
                snapshotEpoch = 1L,
                isProtectedTransition = protected,
            )

            repeat(4) { idx ->
                val result =
                    queue.enqueue(
                        UpdaterSocket.ClientEvent.StatusSnapshot(
                            emission(idx.toLong() + 1L, UpdateRunState.RUNNING, protected = false),
                        ),
                    )
                assertEquals(UpdaterSocket.EnqueueResult.ENQUEUED, result)
            }

            // Ordinary progress frame when full of protected events is preserved in trailing slot.
            assertEquals(
                UpdaterSocket.EnqueueResult.ENQUEUED,
                queue.enqueue(UpdaterSocket.ClientEvent.Emission(emission(10L, UpdateRunState.RUNNING, protected = false))),
            )

            // A 5th protected event overflows the strict hard cap.
            assertEquals(
                UpdaterSocket.EnqueueResult.PROTECTED_OVERFLOW,
                queue.enqueue(
                    UpdaterSocket.ClientEvent.StatusSnapshot(
                        emission(11L, UpdateRunState.CANCELLED, protected = true),
                    ),
                ),
            )

            // Draining delivers the 4 protected snapshots followed by the latest trailing progress frame (seq 10).
            val drained = (1..5).map { assertNotNull(queue.dequeue()) }
            queue.close()
            assertEquals(listOf(1L, 2L, 3L, 4L, 10L), drained.map { it.sequence })
        }

    @Test
    fun `replacing an empty run immediately after COMPLETED still delivers COMPLETED to connected socket`() {
        val updater = Injekt.get<IUpdater>() as Updater
        val emptyCatId = Category.createCategory("Empty Replace Fixture")
        categories += emptyCatId
        val emptyCats = listOf(assertNotNull(Category.getCategoryById(emptyCatId)))

        val (deltaCtx, deltaFrames) = client("delta-replace-empty", mode = "delta")
        UpdaterSocket.addClient(deltaCtx)
        waitFor { deltaFrames.isNotEmpty() }

        val firstRunId = updater.startLibraryUpdate(emptyCats, clear = true, forceAll = true)
        waitFor {
            updater.statusDeprecated.value.runId == firstRunId &&
                updater.statusDeprecated.value.runState == UpdateRunState.COMPLETED
        }
        val secondRunId = updater.startLibraryUpdate(emptyCats, clear = true, forceAll = true)

        waitFor {
            deltaFrames
                .filterIsInstance<UpdateStatusDeltaFrame>()
                .any { it.runId == secondRunId && it.runState == UpdateRunState.COMPLETED }
        }
        val firstCompleted =
            deltaFrames
                .filterIsInstance<UpdateStatusDeltaFrame>()
                .any { it.runId == firstRunId && it.runState == UpdateRunState.COMPLETED }
        assertTrue(firstCompleted, "first run's COMPLETED must reach connected clients even when immediately replaced")
    }

    @Test
    fun `unknown commands use bounded client queue and messages for removed sessions are ignored`() {
        val unblockSlow = CountDownLatch(1)
        val slowPaused = CountDownLatch(1)
        val slowSent = CopyOnWriteArrayList<Any?>()
        val slowCtx = mockk<WsContext>(relaxed = true)
        every { slowCtx.sessionId() } returns "slow-unknown"
        every { slowCtx.queryParam("mode") } returns "delta"
        every { slowCtx.send(any<Any>()) } answers {
            slowSent.add(firstArg())
            slowPaused.countDown()
            unblockSlow.await(10, TimeUnit.SECONDS)
        }
        connected += slowCtx

        UpdaterSocket.addClient(slowCtx)
        assertTrue(slowPaused.await(10, TimeUnit.SECONDS))

        fun unknownMessage(id: String): WsMessageContext {
            val msg = mockk<WsMessageContext>(relaxed = true)
            every { msg.sessionId() } returns id
            every { msg.message() } returns "UNKNOWN_CMD"
            return msg
        }

        // Flooding 65 unknown commands overflows the bounded queue and evicts the lagging session.
        repeat(UpdaterSocket.CLIENT_QUEUE_CAPACITY + 1) {
            UpdaterSocket.handleRequest(unknownMessage("slow-unknown"))
        }
        waitFor { !UpdaterSocket.hasActiveSession("slow-unknown") }
        unblockSlow.countDown()

        // Messages arriving for an already-removed session must be ignored (no direct ctx.send bypass).
        val detachedSent = CopyOnWriteArrayList<Any?>()
        val detachedStatus = mockk<WsMessageContext>(relaxed = true)
        every { detachedStatus.sessionId() } returns "removed-session"
        every { detachedStatus.message() } returns "STATUS"
        every { detachedStatus.send(any<Any>()) } answers { detachedSent.add(firstArg()) }
        UpdaterSocket.handleRequest(detachedStatus)

        val detachedUnknown = mockk<WsMessageContext>(relaxed = true)
        every { detachedUnknown.sessionId() } returns "removed-session"
        every { detachedUnknown.message() } returns "NOPE"
        every { detachedUnknown.send(any<Any>()) } answers { detachedSent.add(firstArg()) }
        UpdaterSocket.handleRequest(detachedUnknown)

        assertTrue(detachedSent.isEmpty(), "removed sessions must not receive direct fallback replies")
    }

    @Test
    fun `trailing progress is promoted into FIFO on dequeue so later text reply cannot overtake it`(): Unit =
        runBlocking {
            val queue = UpdaterSocket.ClientEventQueue(capacity = 2)

            fun emission(seq: Long) =
                UpdateStatusEmission(
                    status = UpdateStatus(running = true, runId = "r-order", runState = UpdateRunState.RUNNING, sequence = seq),
                    changedJobs = emptyList(),
                    snapshotEpoch = 1L,
                    isProtectedTransition = false,
                )

            assertEquals(
                UpdaterSocket.EnqueueResult.ENQUEUED,
                queue.enqueue(UpdaterSocket.ClientEvent.StatusSnapshot(emission(1L))),
            )
            assertEquals(
                UpdaterSocket.EnqueueResult.ENQUEUED,
                queue.enqueue(UpdaterSocket.ClientEvent.StatusSnapshot(emission(2L))),
            )
            assertEquals(
                UpdaterSocket.EnqueueResult.ENQUEUED,
                queue.enqueue(UpdaterSocket.ClientEvent.Emission(emission(3L))),
            )

            // Dequeue first protected snapshot -> promotes trailing progress (seq 3) into FIFO tail.
            assertEquals(1L, assertNotNull(queue.dequeue()).sequence)

            // Later text reply enters after promoted seq 3 (or evicts seq 3 when full, never overtakes it).
            assertEquals(
                UpdaterSocket.EnqueueResult.ENQUEUED,
                queue.enqueue(UpdaterSocket.ClientEvent.TextReply("invalid")),
            )

            val remaining = listOf(assertNotNull(queue.dequeue()), assertNotNull(queue.dequeue()))
            queue.close()
            assertEquals(2L, remaining[0].sequence)
            assertIs<UpdaterSocket.ClientEvent.TextReply>(remaining[1])
        }
}
