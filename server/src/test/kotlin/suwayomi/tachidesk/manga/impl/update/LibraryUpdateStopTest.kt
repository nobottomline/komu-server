package suwayomi.tachidesk.manga.impl.update

import eu.kanade.tachiyomi.source.model.SChapter
import eu.kanade.tachiyomi.source.model.SManga
import eu.kanade.tachiyomi.source.model.SMangaUpdate
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.Category
import suwayomi.tachidesk.manga.impl.CategoryManga
import suwayomi.tachidesk.manga.impl.Chapter
import suwayomi.tachidesk.manga.impl.util.afterDownloadFolderMoved
import suwayomi.tachidesk.manga.impl.util.getChapterDownloadPath
import suwayomi.tachidesk.manga.impl.util.source.GetSource
import suwayomi.tachidesk.manga.model.dataclass.CategoryDataClass
import suwayomi.tachidesk.manga.model.table.CategoryMangaTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import suwayomi.tachidesk.test.createLibraryManga
import java.io.File
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * Komu: a stop reaches the run's in-flight source calls, starts no further
 * title, is addressed by run, and reports CANCELLED only once the run's
 * workers have exited.
 */
class LibraryUpdateStopTest : ApplicationTest() {
    // Collectors run on the I/O pool: one test holds every default thread.
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val categories = mutableListOf<Int>()
    private val sources = mutableListOf<Long>()
    private val server = StallingHttpServer()

    // Every held worker is released at the end, also when a test fails.
    private val releases = mutableListOf<CompletableDeferred<Unit>>()

    private fun release(): CompletableDeferred<Unit> = CompletableDeferred<Unit>().also { releases += it }

    private fun <T> CompletableDeferred<T>.awaitWithin(millis: Long = 10_000): T =
        kotlinx.coroutines.runBlocking { kotlinx.coroutines.withTimeout(millis) { await() } }

    @AfterEach
    fun cleanup() {
        releases.forEach { it.complete(Unit) }
        scope.cancel()
        server.close()
        sources.forEach { GetSource.unregisterSource(it) }
        categories.forEach { Category.removeCategory(it) }
        clearTables(CategoryMangaTable, ChapterTable, MangaTable)
    }

    /** A category holding one library title per name, all from [sourceId]. */
    private fun category(
        sourceId: Long,
        vararg titles: String,
    ): List<CategoryDataClass> {
        val id = Category.createCategory("Library update stop fixture ${categories.size}")
        categories += id
        titles.forEach { title ->
            val manga = createLibraryManga(title)
            transaction { MangaTable.update({ MangaTable.id eq manga }) { it[sourceReference] = sourceId } }
            CategoryManga.addMangaToCategory(manga, id)
        }
        return listOf(assertNotNull(Category.getCategoryById(id)))
    }

    private fun register(source: eu.kanade.tachiyomi.source.Source): Long {
        GetSource.registerSource(source.id to source)
        sources += source.id
        return source.id
    }

    private fun Updater.record(): MutableList<UpdateStatus> {
        val frames = CopyOnWriteArrayList<UpdateStatus>()
        status.onEach { frames.add(it) }.launchIn(scope)
        waitFor { frames.isNotEmpty() }
        // The opening snapshot comes before the subscription: a publication
        // that arrives proves the collector is subscribed (one published
        // before it would be missed, so publish until one arrives).
        val opening = frames.last().sequence
        val deadline = System.currentTimeMillis() + 10_000
        while (frames.none { it.sequence > opening }) {
            check(System.currentTimeMillis() < deadline) { "the collector never subscribed" }
            kotlinx.coroutines.runBlocking { updateStatus(immediate = true) }
            Thread.sleep(50)
        }
        return frames
    }

    private fun onlyChapter(mangaId: Int) = runBlocking { Chapter.getChapterList(mangaId) }.single()

    /** The titles a status lists (every job state but SKIPPED). */
    private fun UpdateStatus.titleCount(): Int =
        mangaStatusMap
            .filterKeys { it != JobStatus.SKIPPED }
            .values
            .sumOf { it.size }

    private fun waitFor(
        timeoutMillis: Long = 10_000,
        condition: () -> Boolean,
    ) {
        val deadline = System.currentTimeMillis() + timeoutMillis
        while (!condition()) {
            check(System.currentTimeMillis() < deadline) { "timed out" }
            Thread.sleep(5)
        }
    }

    @Test
    fun `a stop cancels the run's blocked source calls and starts no further title`() {
        // Production client (with the call-cancellation interceptor); details and chapters stall.
        val sourceId = register(StallingSource(server.baseUrl, "/stall", name = "Stalling stop source"))
        val categories = category(sourceId, "Stop title A", "Stop title B")
        val updater = Updater()
        val frames = updater.record()

        val runId = updater.startLibraryUpdate(categories, clear = true, forceAll = true)
        // One title at a time per source: the first title's details and chapter list.
        server.awaitServed(2)
        val stopped = updater.stopLibraryUpdate(runId)

        assertEquals(LibraryUpdateStopped(runId, UpdateRunState.CANCELLING), stopped)
        waitFor(3_000) { frames.any { it.runId == runId && it.runState == UpdateRunState.CANCELLED } }
        server.awaitClosedByClient(2, 3_000)
        val cancelling = frames.first { it.runId == runId && it.runState == UpdateRunState.CANCELLING }
        assertTrue(cancelling.running, "a stopping run is still running")
        val cancelled = frames.first { it.runId == runId && it.runState == UpdateRunState.CANCELLED }
        assertTrue(cancelling.sequence < cancelled.sequence)
        assertTrue(!cancelled.running)
        val titles =
            cancelled.mangaStatusMap
                .filterKeys { it != JobStatus.SKIPPED }
                .values
                .flatten()
                .map { it.title }
                .sorted()
        assertEquals(listOf("Stop title A", "Stop title B"), titles, "the stopped run keeps its titles")
        Thread.sleep(1_000)
        assertEquals(2, server.accepted.get(), "the second title is never requested: ${server.paths}")

        // A later publication (a status tick) still shows the stopped run's titles.
        kotlinx.coroutines.runBlocking { updater.updateStatus(immediate = true) }
        waitFor { updater.statusDeprecated.value.sequence > cancelled.sequence }
        val later = updater.statusDeprecated.value
        assertEquals(UpdateRunState.CANCELLED, later.runState)
        assertEquals(cancelled.mangaStatusMap, later.mangaStatusMap)
        assertTrue(!later.running)
    }

    @Test
    fun `a stop reaches the source calls while blocked work holds every default thread`() {
        val sourceId = register(StallingSource(server.baseUrl, "/stall", name = "Stalling starvation source"))
        val categories = category(sourceId, "Starvation title")
        val updater = Updater()
        val frames = updater.record()
        val runId = updater.startLibraryUpdate(categories, clear = true, forceAll = true)
        server.awaitServed(2)

        // Every default thread blocks, as six sources blocked in synchronous calls on a six-core phone would.
        val unblock = java.util.concurrent.CountDownLatch(1)
        val threads = Runtime.getRuntime().availableProcessors()
        val blocked = java.util.concurrent.CountDownLatch(threads)
        val hogs =
            (1..threads).map {
                CoroutineScope(Dispatchers.Default).launch {
                    blocked.countDown()
                    unblock.await()
                }
            }
        try {
            assertTrue(blocked.await(10, java.util.concurrent.TimeUnit.SECONDS), "the default pool is held")

            updater.stopLibraryUpdate(runId)

            server.awaitClosedByClient(2, 3_000)
            waitFor(3_000) { frames.any { it.runId == runId && it.runState == UpdateRunState.CANCELLING } }
        } finally {
            unblock.countDown()
            kotlinx.coroutines.runBlocking { hogs.forEach { it.join() } }
        }
        waitFor(3_000) { frames.any { it.runId == runId && it.runState == UpdateRunState.CANCELLED } }
    }

    @Test
    fun `a stop during the chapter commit publishes CANCELLED only after it`() {
        val renamed = java.util.concurrent.atomic.AtomicBoolean(false)
        val source =
            object : UpdateOnlySource() {
                override val id = 0x5107_0006L
                override val name = "Renaming source"

                override suspend fun getMangaUpdate(
                    manga: SManga,
                    chapters: List<SChapter>,
                    fetchDetails: Boolean,
                    fetchChapters: Boolean,
                ) = SMangaUpdate(
                    manga,
                    listOf(
                        SChapter.create().apply {
                            url = "/c/1"
                            name = if (renamed.get()) "Chapter 1 (fixed)" else "Chapter 1"
                            chapter_number = 1f
                        },
                    ),
                )
            }
        val categories = category(register(source), "Commit title")
        val manga = CategoryManga.getCategoryMangaList(categories.first().id).first()
        // The first run stores the chapter; it is then marked downloaded, with its folder.
        val updater = Updater()
        val frames = updater.record()
        val first = updater.startLibraryUpdate(categories, clear = true, forceAll = true)
        waitFor { frames.any { it.runId == first && it.runState == UpdateRunState.COMPLETED } }
        val stored = onlyChapter(manga.id)
        // Read, so the default update filters (unread chapters, never started) keep the title.
        transaction {
            ChapterTable.update({ ChapterTable.id eq stored.id }) {
                it[ChapterTable.isDownloaded] = true
                it[ChapterTable.isRead] = true
                it[ChapterTable.lastReadAt] = 1_700_000_000
            }
        }
        val folderOf = { name: String -> File(runBlocking { getChapterDownloadPath(manga.id, name, null) }) }
        listOf("Chapter 1", "Chapter 1 (fixed)").forEach { folderOf(it).deleteRecursively() }
        folderOf("Chapter 1").mkdirs()
        File(folderOf("Chapter 1"), "page").writeText("page")

        // The second run renames it; the stop comes right after the folder moved.
        renamed.set(true)
        var second: String? = null
        val seenDuringCommit = java.util.concurrent.atomic.AtomicBoolean(false)
        afterDownloadFolderMoved = {
            // The run that is moving the folder is the current one.
            val stopped = updater.stopLibraryUpdate(runId = null)
            Thread.sleep(500)
            // The summary is set with every publication, without a collector in between.
            val summary = updater.statusDeprecated.value
            seenDuringCommit.set(summary.runId == stopped.runId && summary.runState == UpdateRunState.CANCELLED)
        }
        try {
            second = updater.startLibraryUpdate(categories, clear = true, forceAll = true)
            waitFor { frames.any { it.runId == second && it.runState == UpdateRunState.CANCELLED } }
        } finally {
            afterDownloadFolderMoved = null
        }

        assertTrue(!seenDuringCommit.get(), "CANCELLED waits for the commit")
        val after = onlyChapter(manga.id)
        assertEquals("Chapter 1 (fixed)", after.name)
        assertTrue(after.downloaded)
        assertTrue(File(folderOf("Chapter 1 (fixed)"), "page").exists(), "the folder is where the row says")
        folderOf("Chapter 1 (fixed)").deleteRecursively()
    }

    @Test
    fun `CANCELLED waits for a worker that cannot be interrupted`() {
        val entered = CompletableDeferred<Unit>()
        val release = release()
        val stubborn =
            object : UpdateOnlySource() {
                override val id = 0x5107_0001L
                override val name = "Uninterruptible source"

                override suspend fun getMangaUpdate(
                    manga: SManga,
                    chapters: List<SChapter>,
                    fetchDetails: Boolean,
                    fetchChapters: Boolean,
                ): SMangaUpdate {
                    entered.complete(Unit)
                    withContext(NonCancellable) { release.await() }
                    return SMangaUpdate(manga, chapters)
                }
            }
        val categories = category(register(stubborn), "Uninterruptible title")
        val updater = Updater()
        val frames = updater.record()

        val runId = updater.startLibraryUpdate(categories, clear = true, forceAll = true)
        entered.awaitWithin()
        updater.stopLibraryUpdate(runId)

        waitFor { frames.any { it.runId == runId && it.runState == UpdateRunState.CANCELLING } }
        Thread.sleep(1_000)
        assertTrue(frames.none { it.runState == UpdateRunState.CANCELLED }, "the worker has not exited yet")
        assertEquals(UpdateRunState.CANCELLING, updater.statusDeprecated.value.runState)
        assertTrue(updater.statusDeprecated.value.running)
        val graphQl = updater.getStatus()
        assertTrue(graphQl.isRunning, "GraphQL sees the same running work")
        assertEquals(1, graphQl.totalJobs, "and the same titles")
        // A second stop (GraphQL's updateStop has no run id) changes nothing.
        updater.reset()

        release.complete(Unit)
        waitFor(3_000) { frames.any { it.runId == runId && it.runState == UpdateRunState.CANCELLED } }
        assertTrue(!updater.getStatus().isRunning)
        Thread.sleep(500)
        val afterCancelled = frames.dropWhile { it.runState != UpdateRunState.CANCELLED }
        assertTrue(afterCancelled.all { it.runState == UpdateRunState.CANCELLED && !it.running }, "a run never moves back: $afterCancelled")
        val titles =
            updater.statusDeprecated.value.mangaStatusMap
                .filterKeys { it != JobStatus.SKIPPED }
                .values
                .sumOf { it.size }
        assertEquals(1, titles, "the stopped run keeps its title")

        // Neither does a stop after CANCELLED erase it: only a newer run does.
        val before = updater.statusDeprecated.value.sequence
        updater.reset()
        waitFor { updater.statusDeprecated.value.sequence > before }
        val afterReset = updater.statusDeprecated.value
        assertEquals(UpdateRunState.CANCELLED, afterReset.runState)
        assertEquals(1, afterReset.titleCount())
    }

    @Test
    fun `a run started while the previous one is stopping never shows its titles`() {
        val entered = CompletableDeferred<Unit>()
        val release = release()
        val stubborn =
            object : UpdateOnlySource() {
                override val id = 0x5107_0003L
                override val name = "Uninterruptible source B"

                override suspend fun getMangaUpdate(
                    manga: SManga,
                    chapters: List<SChapter>,
                    fetchDetails: Boolean,
                    fetchChapters: Boolean,
                ): SMangaUpdate {
                    entered.complete(Unit)
                    withContext(NonCancellable) { release.await() }
                    return SMangaUpdate(manga, chapters)
                }
            }
        val first = category(register(stubborn), "Stopping run title")
        val updater = Updater()
        val frames = updater.record()
        val runA = updater.startLibraryUpdate(first, clear = true, forceAll = true)
        entered.awaitWithin()
        updater.stopLibraryUpdate(runA)

        // B is held as it starts, before it clears the queue, and stopped there.
        val queued = CompletableDeferred<Unit>()
        updater.beforeSync = { id ->
            if (id != runA) {
                queued.complete(Unit)
                withContext(NonCancellable) { release.await() }
            }
        }
        val runB = updater.startLibraryUpdate(category(stubborn.id), clear = true, forceAll = true)
        queued.awaitWithin()
        assertEquals(LibraryUpdateStopped(runB, UpdateRunState.CANCELLING), updater.stopLibraryUpdate(runB))
        release.complete(Unit)

        waitFor(3_000) { frames.any { it.runId == runB && it.runState == UpdateRunState.CANCELLED } }
        val ofB = frames.filter { it.runId == runB }
        assertTrue(ofB.all { frame -> frame.mangaStatusMap.values.all { it.isEmpty() } }, "no status of B lists A's title: $ofB")
        assertTrue(ofB.all { it.categoryStatusMap.values.all { it.isEmpty() } }, "nor A's categories")
    }

    @Test
    fun `a worker failing after the stop changes none of the run's titles`() {
        val entered = CompletableDeferred<Unit>()
        val release = release()
        val failing =
            object : UpdateOnlySource() {
                override val id = 0x5107_0004L
                override val name = "Failing source"

                override suspend fun getMangaUpdate(
                    manga: SManga,
                    chapters: List<SChapter>,
                    fetchDetails: Boolean,
                    fetchChapters: Boolean,
                ): SMangaUpdate {
                    entered.complete(Unit)
                    withContext(NonCancellable) { release.await() }
                    // Not an Exception: it passes the job's catch and fails the worker's flow.
                    throw NoClassDefFoundError("fixture")
                }
            }
        val categories = category(register(failing), "Failing title A", "Failing title B")
        val updater = Updater()
        val frames = updater.record()
        val runId = updater.startLibraryUpdate(categories, clear = true, forceAll = true)
        entered.awaitWithin()
        updater.stopLibraryUpdate(runId)
        waitFor { frames.any { it.runId == runId && it.runState == UpdateRunState.CANCELLING } }

        release.complete(Unit)

        waitFor(3_000) { frames.any { it.runId == runId && it.runState == UpdateRunState.CANCELLED } }
        val cancelled = frames.last { it.runId == runId }
        assertTrue(cancelled.mangaStatusMap[JobStatus.FAILED].isNullOrEmpty(), "nothing is marked FAILED after the stop: $cancelled")
        assertEquals(2, cancelled.titleCount())
    }

    @Test
    fun `a worker failure on the last title ends the run`() {
        val broken =
            object : UpdateOnlySource() {
                override val id = 0x5107_0005L
                override val name = "Broken source"

                override suspend fun getMangaUpdate(
                    manga: SManga,
                    chapters: List<SChapter>,
                    fetchDetails: Boolean,
                    fetchChapters: Boolean,
                ): SMangaUpdate = throw NoClassDefFoundError("fixture")
            }
        val categories = category(register(broken), "Broken title")
        val updater = Updater()
        val frames = updater.record()

        val runId = updater.startLibraryUpdate(categories, clear = true, forceAll = true)

        waitFor(3_000) { frames.any { it.runId == runId && it.runState?.isTerminal == true } }
        val terminal = frames.first { it.runId == runId && it.runState?.isTerminal == true }
        assertEquals(UpdateRunState.COMPLETED, terminal.runState)
        assertEquals(listOf("Broken title"), terminal.mangaStatusMap[JobStatus.FAILED]?.map { it.title })
    }

    @Test
    fun `a stop for a run that is no longer current changes nothing`() {
        val sourceId = register(StallingSource(server.baseUrl, "/stall", name = "Stalling stale-stop source"))
        val updater = Updater()
        val frames = updater.record()
        val first = updater.startLibraryUpdate(category(sourceId), clear = true, forceAll = true)
        waitFor { updater.statusDeprecated.value.let { it.runId == first && it.runState == UpdateRunState.COMPLETED } }

        val second = updater.startLibraryUpdate(category(sourceId, "Stale stop title"), clear = true, forceAll = true)
        server.awaitServed(2)
        val stale = updater.stopLibraryUpdate(first)

        assertEquals(LibraryUpdateStopped(second, UpdateRunState.RUNNING), stale)
        Thread.sleep(500)
        assertTrue(frames.none { it.runId == second && it.runState == UpdateRunState.CANCELLING }, "the newer run goes on")
        assertEquals(0, server.closedByClient.get(), "its calls are still open")

        assertEquals(LibraryUpdateStopped(second, UpdateRunState.CANCELLING), updater.stopLibraryUpdate(second))
        waitFor(3_000) { frames.any { it.runId == second && it.runState == UpdateRunState.CANCELLED } }
        assertEquals(
            LibraryUpdateStopped(second, UpdateRunState.CANCELLED),
            updater.stopLibraryUpdate(second),
            "a repeated stop of an ended run changes nothing",
        )
    }
}
