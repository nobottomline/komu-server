package suwayomi.tachidesk.manga.impl

import app.komu.covers.CoverCacheWriter
import app.komu.covers.FullSizeCovers
import app.komu.covers.SyntheticCovers.art
import app.komu.covers.SyntheticCovers.cropped
import app.komu.covers.SyntheticCovers.jpeg
import com.sun.net.httpserver.HttpServer
import eu.kanade.tachiyomi.source.Source
import eu.kanade.tachiyomi.source.model.MangasPage
import eu.kanade.tachiyomi.source.model.SManga
import io.mockk.mockk
import kotlinx.coroutines.runBlocking
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.manga.impl.MangaList.insertOrUpdate
import suwayomi.tachidesk.manga.impl.update.StallingSource
import suwayomi.tachidesk.manga.impl.util.source.GetSource
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.server.ApplicationDirs
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import suwayomi.tachidesk.test.createLibraryManga
import uy.kohesive.injekt.injectLazy
import java.io.File
import java.net.InetAddress
import java.net.InetSocketAddress
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * Upstream #2417 reconciled with ADR-0084, end to end through
 * `Manga.updateMangaDatabase` and `Manga.getMangaThumbnail` (the thumbnail
 * endpoint's entry point): a details refresh never deletes a cover, a new
 * cover URL replaces it only once the new image has been fetched, and a
 * dead source or an uninstalled extension keeps serving the cached cover.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MangaCoverRefreshTest : ApplicationTest() {
    private val applicationDirs: ApplicationDirs by injectLazy()
    private val oldCover = jpeg(cropped(art(seed = 31), 175, 238))
    private val newCover = jpeg(cropped(art(seed = 32), 175, 238))
    private val requests = ConcurrentHashMap<String, AtomicInteger>()
    private val mangaIds = mutableListOf<Int>()

    @Volatile
    private var duringRequest: () -> Unit = {}

    /** Whether `/flaky.jpg` answers (with the new cover) or fails with 503. */
    @Volatile
    private var flakyUp = false

    private val fixture: HttpServer =
        HttpServer.create(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0).apply {
            createContext("/") { exchange ->
                val path = exchange.requestURI.path
                requests.computeIfAbsent(path) { AtomicInteger() }.incrementAndGet()
                duringRequest()
                val body =
                    when (path) {
                        "/old.jpg" -> oldCover
                        "/new.jpg" -> newCover
                        "/flaky.jpg" -> newCover.takeIf { flakyUp }
                        else -> null
                    }
                if (body == null) {
                    exchange.sendResponseHeaders(503, -1)
                } else {
                    exchange.responseHeaders.add("Content-Type", "image/jpeg")
                    exchange.sendResponseHeaders(200, body.size.toLong())
                    exchange.responseBody.use { it.write(body) }
                }
                exchange.close()
            }
            start()
        }

    private val base = "http://127.0.0.1:${fixture.address.port}"
    private val source = StallingSource(base, "/details", name = "Cover refresh source")

    init {
        GetSource.registerSource(source.id to source)
    }

    private fun requestsTo(path: String) = requests[path]?.get() ?: 0

    private val coverDirs get() = listOf(applicationDirs.thumbnailDownloadsRoot, applicationDirs.tempThumbnailCacheRoot)

    /** A manga whose cover was cached from `/old.jpg` before [fetchedSecondsAgo]. */
    private fun mangaWithCachedCover(
        sourceId: Long = source.id,
        inLibrary: Boolean = true,
        fetchedSecondsAgo: Long = 3600,
    ): Pair<Int, List<File>> {
        val mangaId = createLibraryManga("COVER_REFRESH_${System.nanoTime()}")
        mangaIds += mangaId
        transaction {
            MangaTable.update({ MangaTable.id eq mangaId }) {
                it[sourceReference] = sourceId
                it[MangaTable.inLibrary] = inLibrary
                it[thumbnail_url] = "$base/old.jpg"
                it[thumbnailUrlLastFetched] = Instant.now().epochSecond - fetchedSecondsAgo
                it[initialized] = true
            }
        }
        val written = Instant.now().minusSeconds(fetchedSecondsAgo / 2).toEpochMilli()
        val files =
            coverDirs.map { dir ->
                File(dir).mkdirs()
                File(dir)
                    .listFiles()
                    .orEmpty()
                    .filter { it.name.startsWith("$mangaId.") }
                    .forEach(File::delete)
                File(dir, "$mangaId.jpg").apply {
                    writeBytes(oldCover)
                    setLastModified(written)
                }
            }
        return mangaId to files
    }

    private fun stored(mangaId: Int) = transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }

    private fun refreshDetails(
        mangaId: Int,
        thumbnailUrl: String?,
    ) {
        val entry = stored(mangaId)
        val remote =
            SManga.create().apply {
                title = entry[MangaTable.title]
                url = entry[MangaTable.url]
                thumbnail_url = thumbnailUrl
            }
        runBlocking { Manga.updateMangaDatabase(entry, mockk<Source>(relaxed = true), remote) }
    }

    /** What a backup restore does for a changed cover URL: record it and supersede the cover, in one transaction. */
    private fun restoreCoverUrl(
        mangaId: Int,
        thumbnailUrl: String,
    ) = transaction {
        MangaTable.update({ MangaTable.id eq mangaId }) {
            it[thumbnail_url] = thumbnailUrl
            it[thumbnailUrlLastFetched] = Instant.now().epochSecond
        }
        Manga.supersedeThumbnail(mangaId)
    }

    private val library get() = File(applicationDirs.thumbnailDownloadsRoot)

    private fun thumbnail(mangaId: Int) = runBlocking { Manga.getMangaThumbnail(mangaId) }.first.use { it.readAllBytes() }

    @Test
    fun `an unchanged cover url keeps the cached cover and its fetch time`() {
        val (mangaId, files) = mangaWithCachedCover()
        val fetched = stored(mangaId)[MangaTable.thumbnailUrlLastFetched]

        refreshDetails(mangaId, "$base/old.jpg")

        files.forEach { assertArrayEquals(oldCover, it.readBytes(), "${it.path} is kept") }
        assertEquals(fetched, stored(mangaId)[MangaTable.thumbnailUrlLastFetched], "nothing to refetch")
        assertArrayEquals(oldCover, thumbnail(mangaId))
        assertEquals(0, requestsTo("/old.jpg"), "a current cover is served from the cache")
    }

    @Test
    fun `a missing cover url keeps the cached cover and the stored url`() {
        val (mangaId, files) = mangaWithCachedCover()
        val fetched = stored(mangaId)[MangaTable.thumbnailUrlLastFetched]

        refreshDetails(mangaId, null)
        refreshDetails(mangaId, "")

        files.forEach { assertArrayEquals(oldCover, it.readBytes()) }
        assertEquals("$base/old.jpg", stored(mangaId)[MangaTable.thumbnail_url])
        assertEquals(fetched, stored(mangaId)[MangaTable.thumbnailUrlLastFetched])
    }

    @Test
    fun `a changed cover url whose image cannot be fetched keeps serving the cached cover`() {
        val (mangaId, files) = mangaWithCachedCover()

        refreshDetails(mangaId, "$base/dead.jpg")

        val row = stored(mangaId)
        assertEquals("$base/dead.jpg", row[MangaTable.thumbnail_url])
        assertTrue(row[MangaTable.thumbnailUrlLastFetched] > Instant.now().epochSecond - 60, "the new url is recorded")
        files.forEach { assertArrayEquals(oldCover, it.readBytes(), "the refresh deletes nothing") }

        assertArrayEquals(oldCover, thumbnail(mangaId), "the dead source's cover is the cached one")
        assertEquals(1, requestsTo("/dead.jpg"))
        assertArrayEquals(oldCover, thumbnail(mangaId))
        assertEquals(1, requestsTo("/dead.jpg"), "the dead source is not asked on every request")
        files.forEach { assertArrayEquals(oldCover, it.readBytes(), "a failed refresh deletes nothing") }
    }

    @Test
    fun `a changed cover url replaces the cached cover once the new image is fetched`() {
        val (mangaId, files) = mangaWithCachedCover()
        refreshDetails(mangaId, "$base/new.jpg")

        assertArrayEquals(newCover, thumbnail(mangaId))
        val library = File(applicationDirs.thumbnailDownloadsRoot, "$mangaId.jpg")
        assertArrayEquals(newCover, library.readBytes(), "the library copy is replaced")
        assertEquals(1, requestsTo("/new.jpg"))
        assertArrayEquals(newCover, thumbnail(mangaId))
        assertEquals(1, requestsTo("/new.jpg"), "the replaced cover is current")
    }

    @Test
    fun `a refresh overtaken by another url change answers its request and keeps the cache`() {
        val (mangaId, files) = mangaWithCachedCover()
        refreshDetails(mangaId, "$base/new.jpg")
        duringRequest = { Manga.supersedeThumbnail(mangaId) }

        assertArrayEquals(newCover, thumbnail(mangaId), "the request gets the fetched bytes")
        assertArrayEquals(oldCover, File(applicationDirs.thumbnailDownloadsRoot, "$mangaId.jpg").readBytes(), "nothing published")

        duringRequest = {}
        assertArrayEquals(newCover, thumbnail(mangaId))
        assertArrayEquals(newCover, File(applicationDirs.thumbnailDownloadsRoot, "$mangaId.jpg").readBytes())
    }

    @Test
    fun `a stale cover outside the library is kept when its source fails`() {
        val (mangaId, files) = mangaWithCachedCover(inLibrary = false)
        refreshDetails(mangaId, "$base/dead.jpg")

        assertArrayEquals(oldCover, thumbnail(mangaId))
        assertEquals(1, requestsTo("/dead.jpg"))
        assertArrayEquals(oldCover, File(applicationDirs.tempThumbnailCacheRoot, "$mangaId.jpg").readBytes())
    }

    @Test
    fun `a stale temporary cover promoted to the library stays stale and is refreshed once its source recovers`() {
        val (mangaId, files) = mangaWithCachedCover()
        val libraryCopy = File(library, "$mangaId.jpg")
        libraryCopy.delete() // only the temporary cache holds the cover
        refreshDetails(mangaId, "$base/flaky.jpg")

        assertArrayEquals(oldCover, thumbnail(mangaId), "the source fails: the stale temporary cover answers")
        assertEquals(1, requestsTo("/flaky.jpg"))
        assertArrayEquals(oldCover, libraryCopy.readBytes(), "promoted to the library")
        assertEquals(CoverCacheWriter.STALE_MODIFIED, libraryCopy.lastModified(), "and still stale there")

        flakyUp = true
        assertArrayEquals(oldCover, thumbnail(mangaId), "the library copy waits for the same backoff")
        assertEquals(1, requestsTo("/flaky.jpg"), "a dead source is asked once per window for both caches")

        CoverCacheWriter.refreshBackoff.succeeded(mangaId) // the window has passed
        assertArrayEquals(newCover, thumbnail(mangaId), "refreshed once the source answers")
        assertArrayEquals(newCover, libraryCopy.readBytes())
        assertEquals(2, requestsTo("/flaky.jpg"))
        assertArrayEquals(newCover, thumbnail(mangaId))
        assertEquals(2, requestsTo("/flaky.jpg"), "current now")
        assertArrayEquals(oldCover, files.last().readBytes(), "the temporary copy waits for its own next request")
    }

    @Test
    fun `a cover cached in the same second as the url change is refreshed`() {
        val (mangaId, files) = mangaWithCachedCover()
        // Written just now: the URL change below records the same (truncated) second.
        val justNow = System.currentTimeMillis()
        files.forEach { it.setLastModified(justNow) }

        refreshDetails(mangaId, "$base/new.jpg")

        files.forEach { assertEquals(CoverCacheWriter.STALE_MODIFIED, it.lastModified(), "${it.path} is superseded") }
        assertArrayEquals(newCover, thumbnail(mangaId))
        assertArrayEquals(newCover, File(library, "$mangaId.jpg").readBytes())
    }

    @Test
    fun `a cover published between the url change and its commit is stale after the commit`() {
        val (mangaId, files) = mangaWithCachedCover()
        files.forEach(File::delete)
        val gate = FullSizeCovers.publication

        transaction {
            MangaTable.update({ MangaTable.id eq mangaId }) {
                it[thumbnail_url] = "$base/new.jpg"
                it[thumbnailUrlLastFetched] = Instant.now().epochSecond
            }
            Manga.supersedeThumbnail(mangaId)
            // A fetch that still reads the old URL (not committed yet) caches its cover now.
            CoverCacheWriter
                .save(gate, mangaId, gate.generation(mangaId), library, oldCover.inputStream(), "image/jpeg")
                .also { assertTrue(it.cached) }
                .stream
                .close()
        }

        val libraryCopy = File(library, "$mangaId.jpg")
        assertEquals(CoverCacheWriter.STALE_MODIFIED, libraryCopy.lastModified(), "marked stale again after commit")
        assertArrayEquals(newCover, thumbnail(mangaId))
        assertArrayEquals(newCover, libraryCopy.readBytes())
    }

    @Test
    fun `a new url resets the backoff of the previous one`() {
        val (mangaId, _) = mangaWithCachedCover()
        refreshDetails(mangaId, "$base/dead.jpg")
        val changedAt = stored(mangaId)[MangaTable.thumbnailUrlLastFetched]
        assertArrayEquals(oldCover, thumbnail(mangaId))
        assertEquals(1, requestsTo("/dead.jpg"))

        refreshDetails(mangaId, "$base/new.jpg")
        // Within the same second: the same `staleBefore`, so only the reset lets it try at once.
        transaction { MangaTable.update({ MangaTable.id eq mangaId }) { it[thumbnailUrlLastFetched] = changedAt } }
        assertArrayEquals(newCover, thumbnail(mangaId))
        assertEquals(1, requestsTo("/new.jpg"))
    }

    @Test
    fun `a browse refresh that changes the cover url keeps the cached cover until the new one is fetched`() {
        val (mangaId, files) = mangaWithCachedCover(inLibrary = false)
        val entry = stored(mangaId)
        val fetchedBefore = entry[MangaTable.thumbnailUrlLastFetched]

        MangasPage(
            listOf(
                SManga.create().apply {
                    url = entry[MangaTable.url]
                    title = entry[MangaTable.title]
                    thumbnail_url = "$base/new.jpg"
                },
            ),
            false,
        ).insertOrUpdate(source.id)

        val row = stored(mangaId)
        assertEquals("$base/new.jpg", row[MangaTable.thumbnail_url])
        assertTrue(row[MangaTable.thumbnailUrlLastFetched] > fetchedBefore)
        files.forEach {
            assertArrayEquals(oldCover, it.readBytes(), "${it.path} is kept")
            assertEquals(CoverCacheWriter.STALE_MODIFIED, it.lastModified(), "${it.path} is superseded")
        }
        assertArrayEquals(newCover, thumbnail(mangaId))
        assertArrayEquals(newCover, File(applicationDirs.tempThumbnailCacheRoot, "$mangaId.jpg").readBytes())
    }

    @Test
    fun `an uninstalled source serves a current cached cover without a network request`() {
        for (inLibrary in listOf(true, false)) {
            val (mangaId, files) = mangaWithCachedCover(sourceId = UNINSTALLED_SOURCE_ID, inLibrary = inLibrary)

            assertArrayEquals(oldCover, thumbnail(mangaId), "in library: $inLibrary")
            assertEquals(0, requests.values.sumOf { it.get() }, "no request for a current cover of an uninstalled source")
            files.forEach { assertArrayEquals(oldCover, it.readBytes()) }
        }
    }

    @Test
    fun `an uninstalled source takes a restored cover url when it is reachable`() {
        for (inLibrary in listOf(true, false)) {
            requests.clear()
            val (mangaId, _) = mangaWithCachedCover(sourceId = UNINSTALLED_SOURCE_ID, inLibrary = inLibrary)
            restoreCoverUrl(mangaId, "$base/new.jpg")

            assertArrayEquals(newCover, thumbnail(mangaId), "in library: $inLibrary")
            assertEquals(1, requestsTo("/new.jpg"))
            val dir = if (inLibrary) applicationDirs.thumbnailDownloadsRoot else applicationDirs.tempThumbnailCacheRoot
            assertArrayEquals(newCover, File(dir, "$mangaId.jpg").readBytes())
            assertArrayEquals(newCover, thumbnail(mangaId))
            assertEquals(1, requestsTo("/new.jpg"), "current now")
        }
    }

    @Test
    fun `an uninstalled source keeps its cached cover when a restored url is unreachable`() {
        for (inLibrary in listOf(true, false)) {
            requests.clear()
            val (mangaId, files) = mangaWithCachedCover(sourceId = UNINSTALLED_SOURCE_ID, inLibrary = inLibrary)
            restoreCoverUrl(mangaId, "$base/dead.jpg")

            assertArrayEquals(oldCover, thumbnail(mangaId), "in library: $inLibrary")
            assertArrayEquals(oldCover, thumbnail(mangaId))
            assertEquals(1, requestsTo("/dead.jpg"), "asked once, then the backoff")
            files.forEach { assertArrayEquals(oldCover, it.readBytes(), "${it.path} is kept") }
        }
    }

    @AfterEach
    fun tearDown() {
        duringRequest = {}
        flakyUp = false
        requests.clear()
        mangaIds.forEach { id ->
            CoverCacheWriter.refreshBackoff.succeeded(id)
            coverDirs.forEach { dir ->
                File(dir)
                    .listFiles()
                    .orEmpty()
                    .filter { it.name.startsWith("$id.") }
                    .forEach(File::delete)
            }
        }
        mangaIds.clear()
        clearTables(MangaTable)
    }

    @AfterAll
    fun stopFixture() {
        GetSource.unregisterSource(source.id)
        fixture.stop(0)
    }

    private companion object {
        const val UNINSTALLED_SOURCE_ID = 7_310_000_000_000_001L
    }
}
