package suwayomi.tachidesk.manga.impl.update

import eu.kanade.tachiyomi.source.model.SChapter
import eu.kanade.tachiyomi.source.model.SManga
import eu.kanade.tachiyomi.source.model.SMangaUpdate
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.launch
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
import suwayomi.tachidesk.server.serverConfig
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import suwayomi.tachidesk.test.createLibraryManga
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * Komu: `server.maxUpdateSourcesInParallel` defaults to `0` (inherit
 * `maxSourcesInParallel`) and can override update parallelism independently
 * without changing `maxSourcesInParallel` used by `DownloadManager`.
 */
class UpdaterParallelismLimitTest : ApplicationTest() {
    private val categories = mutableListOf<Int>()
    private val sources = mutableListOf<Long>()
    private val releases = mutableListOf<CompletableDeferred<Unit>>()

    @AfterEach
    fun cleanup() {
        releases.forEach { it.complete(Unit) }
        sources.forEach { GetSource.unregisterSource(it) }
        sources.clear()
        categories.forEach { Category.removeCategory(it) }
        categories.clear()
        clearTables(CategoryMangaTable, ChapterTable, MangaTable)
    }

    private fun waitFor(
        timeoutMillis: Long = 10_000,
        condition: () -> Boolean,
    ) {
        val deadline = System.currentTimeMillis() + timeoutMillis
        while (!condition()) {
            check(System.currentTimeMillis() < deadline) { "timed out waiting for condition" }
            Thread.sleep(10)
        }
    }

    @Test
    fun `effectiveUpdateParallelism inherits shared limit when zero and clamps overrides`() {
        assertEquals(6, Updater.effectiveUpdateParallelism(sharedLimit = 6, updateLimit = 0))
        assertEquals(2, Updater.effectiveUpdateParallelism(sharedLimit = 6, updateLimit = 2))
        assertEquals(1, Updater.effectiveUpdateParallelism(sharedLimit = 0, updateLimit = 0))
        assertEquals(20, Updater.effectiveUpdateParallelism(sharedLimit = 6, updateLimit = 99))
    }

    @Test
    fun `initial semaphore permits match configured update limit synchronously at construction`() {
        val updater = Updater(MutableStateFlow(6), MutableStateFlow(2))
        assertEquals(2, updater.currentMaxSourcesInParallel)
        assertEquals(2, updater.availableUpdatePermits)

        val inherited = Updater(MutableStateFlow(4), MutableStateFlow(0))
        assertEquals(4, inherited.currentMaxSourcesInParallel)
        assertEquals(4, inherited.availableUpdatePermits)
    }

    @Test
    fun `default zero inherits maxSourcesInParallel and positive override caps only updater`() {
        assertEquals(0, serverConfig.maxUpdateSourcesInParallel.value)

        val sharedLimit = MutableStateFlow(6)
        val updateLimit = MutableStateFlow(0)
        val updater = Updater(sharedLimit, updateLimit)
        waitFor { updater.currentMaxSourcesInParallel == 6 && updater.availableUpdatePermits == 6 }

        // Changing shared limit while update limit is 0 updates updater permits.
        sharedLimit.value = 4
        waitFor { updater.currentMaxSourcesInParallel == 4 && updater.availableUpdatePermits == 4 }

        // Setting maxUpdateSourcesInParallel = 2 while maxSourcesInParallel = 6 caps updater at 2
        // while keeping the shared limit at 6 for DownloadManager.
        sharedLimit.value = 6
        updateLimit.value = 2
        waitFor { updater.currentMaxSourcesInParallel == 2 && updater.availableUpdatePermits == 2 }
        assertEquals(6, sharedLimit.value)

        // Resetting update limit back to 0 inherits maxSourcesInParallel = 6 again.
        updateLimit.value = 0
        waitFor { updater.currentMaxSourcesInParallel == 6 && updater.availableUpdatePermits == 6 }
    }

    @Test
    fun `runtime source concurrency respects maxUpdateSourcesInParallel override`() {
        val sharedLimit = MutableStateFlow(6)
        val updateLimit = MutableStateFlow(2)
        val updater = Updater(sharedLimit, updateLimit)
        waitFor { updater.currentMaxSourcesInParallel == 2 && updater.availableUpdatePermits == 2 }

        val inFlight = AtomicInteger(0)
        val maxObserved = AtomicInteger(0)
        val twoInFlight = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>().also { releases += it }

        val catId = Category.createCategory("Parallelism override fixture")
        categories += catId
        (0 until 4).forEach { idx ->
            val srcId = 82_100L + idx
            val source =
                object : UpdateOnlySource() {
                    override val id: Long = srcId
                    override val name: String = "ParallelSource-$idx"

                    override suspend fun getMangaUpdate(
                        manga: SManga,
                        chapters: List<SChapter>,
                        fetchDetails: Boolean,
                        fetchChapters: Boolean,
                    ): SMangaUpdate {
                        val current = inFlight.incrementAndGet()
                        maxObserved.accumulateAndGet(current, ::maxOf)
                        if (current >= 2) twoInFlight.complete(Unit)
                        try {
                            release.await()
                        } finally {
                            inFlight.decrementAndGet()
                        }
                        return SMangaUpdate(
                            manga,
                            listOf(
                                SChapter.create().apply {
                                    url = "/ch/$idx"
                                    name = "Chapter 1"
                                },
                            ),
                        )
                    }
                }
            GetSource.registerSource(srcId to source)
            sources += srcId
            val mangaId = createLibraryManga("Parallel Title $idx")
            transaction { MangaTable.update({ MangaTable.id eq mangaId }) { it[sourceReference] = srcId } }
            CategoryManga.addMangaToCategory(mangaId, catId)
        }

        val cats: List<CategoryDataClass> = listOf(assertNotNull(Category.getCategoryById(catId)))
        val runId = updater.startLibraryUpdate(cats, clear = true, forceAll = true)

        runBlocking { withTimeout(10_000) { twoInFlight.await() } }
        Thread.sleep(200)
        assertEquals(2, maxObserved.get(), "at most 2 sources must run concurrently when maxUpdateSourcesInParallel=2")
        assertEquals(6, sharedLimit.value, "DownloadManager's maxSourcesInParallel must remain 6")

        release.complete(Unit)
        waitFor { updater.statusDeprecated.value.runId == runId && updater.statusDeprecated.value.runState == UpdateRunState.COMPLETED }
        assertTrue(maxObserved.get() <= 2)
    }

    @Test
    fun `lowering then raising maxUpdateSourcesInParallel admits waiting sources without waiting for running ones`() {
        val sharedLimit = MutableStateFlow(6)
        val updateLimit = MutableStateFlow(2)
        val updater = Updater(sharedLimit, updateLimit)
        assertEquals(2, updater.currentMaxSourcesInParallel)

        val inFlight = AtomicInteger(0)
        val twoRunning = CompletableDeferred<Unit>()
        val fourRunning = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>().also { releases += it }

        val catId = Category.createCategory("Dynamic limit raise fixture")
        categories += catId
        (0 until 4).forEach { idx ->
            val srcId = 82_200L + idx
            val source =
                object : UpdateOnlySource() {
                    override val id: Long = srcId
                    override val name: String = "DynamicSource-$idx"

                    override suspend fun getMangaUpdate(
                        manga: SManga,
                        chapters: List<SChapter>,
                        fetchDetails: Boolean,
                        fetchChapters: Boolean,
                    ): SMangaUpdate {
                        val current = inFlight.incrementAndGet()
                        if (current >= 2) twoRunning.complete(Unit)
                        if (current >= 4) fourRunning.complete(Unit)
                        try {
                            release.await()
                        } finally {
                            inFlight.decrementAndGet()
                        }
                        return SMangaUpdate(
                            manga,
                            listOf(
                                SChapter.create().apply {
                                    url = "/dyn/$idx"
                                    name = "Chapter 1"
                                },
                            ),
                        )
                    }
                }
            GetSource.registerSource(srcId to source)
            sources += srcId
            val mangaId = createLibraryManga("Dynamic Title $idx")
            transaction { MangaTable.update({ MangaTable.id eq mangaId }) { it[sourceReference] = srcId } }
            CategoryManga.addMangaToCategory(mangaId, catId)
        }

        val cats: List<CategoryDataClass> = listOf(assertNotNull(Category.getCategoryById(catId)))
        val runId = updater.startLibraryUpdate(cats, clear = true, forceAll = true)

        runBlocking { withTimeout(10_000) { twoRunning.await() } }

        // Lower 2 -> 1 while both sources are active, then immediately raise 1 -> 4.
        updateLimit.value = 1
        waitFor { updater.currentMaxSourcesInParallel == 1 }
        updateLimit.value = 4

        // The 3rd and 4th sources must enter immediately without releasing the first two.
        runBlocking { withTimeout(10_000) { fourRunning.await() } }
        assertEquals(4, inFlight.get())

        release.complete(Unit)
        waitFor { updater.statusDeprecated.value.runId == runId && updater.statusDeprecated.value.runState == UpdateRunState.COMPLETED }
    }

    @Test
    fun `DynamicPermitGate cancellation between grant and notify never leaks permits`() =
        runBlocking {
            val cancelHookArmed = AtomicBoolean(false)
            val waiterToCancel = java.util.concurrent.atomic.AtomicReference<kotlinx.coroutines.Job?>()
            val waiterCancelDone = CountDownLatch(1)

            val gate =
                Updater.DynamicPermitGate(
                    initialLimit = 1,
                    beforeNotifyWaiter = {
                        if (cancelHookArmed.compareAndSet(true, false)) {
                            waiterToCancel.get()?.cancel()
                            waiterCancelDone.await(5, TimeUnit.SECONDS)
                        }
                    },
                )

            val aEntered = CompletableDeferred<Unit>()
            val aRelease = CompletableDeferred<Unit>()
            val bWaiting = CompletableDeferred<Unit>()

            val jobA =
                launch(Dispatchers.IO) {
                    gate.withPermit {
                        aEntered.complete(Unit)
                        aRelease.await()
                    }
                }
            withTimeout(5_000) { aEntered.await() }

            val jobB =
                launch(Dispatchers.IO) {
                    bWaiting.complete(Unit)
                    try {
                        gate.withPermit {
                            // Never runs if cancelled before notify.
                        }
                    } finally {
                        waiterCancelDone.countDown()
                    }
                }
            waiterToCancel.set(jobB)
            withTimeout(5_000) { bWaiting.await() }
            waitFor { gate.availablePermits == 0 }
            // Give B a moment to park inside acquire() before arming the hook.
            Thread.sleep(50)
            cancelHookArmed.set(true)

            aRelease.complete(Unit)
            withTimeout(5_000) {
                jobA.join()
                jobB.join()
            }

            assertEquals(1, gate.availablePermits, "cancelled waiter must return its granted permit")

            // A third caller C must acquire the permit immediately.
            val cAcquired = CompletableDeferred<Unit>()
            withTimeout(5_000) {
                gate.withPermit {
                    cAcquired.complete(Unit)
                }
            }
            assertTrue(cAcquired.isCompleted)
            assertEquals(1, gate.availablePermits)
        }
}
