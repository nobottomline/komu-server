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
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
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
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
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
}
