package app.komu.covers

import app.komu.covers.SyntheticCovers.art
import app.komu.covers.SyntheticCovers.cropped
import app.komu.covers.SyntheticCovers.jpeg
import app.komu.covers.SyntheticCovers.png
import kotlinx.coroutines.runBlocking
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File
import java.io.IOException

/**
 * Upstream #2417 under ADR-0084: a stale cover (cached before its URL
 * changed) is replaced only by a fetched image, through the gate, and is
 * kept and served whenever the refresh fails.
 */
class CoverStaleRefreshTest {
    @TempDir
    lateinit var root: File

    private val gate = CoverPublicationGate()
    private val mangaId = 41
    private val oldCover = jpeg(cropped(art(seed = 21), 175, 238))
    private val newCover = jpeg(cropped(art(seed = 22), 175, 238))
    private var now = 1_000_000L
    private val backoff = CoverRefreshBackoff(clock = { now })

    private val dir by lazy { File(root, "thumbnails").apply { mkdirs() } }

    /** A cover cached at [modified], before the URL change at [STALE_BEFORE]. */
    private fun cached(
        bytes: ByteArray = oldCover,
        name: String = "$mangaId.jpg",
        modified: Long = STALE_BEFORE - 60_000,
    ) = File(dir, name).apply {
        writeBytes(bytes)
        setLastModified(modified)
    }

    private fun response(
        bytes: ByteArray,
        code: Int = 200,
        type: String = "image/jpeg",
    ) = Response
        .Builder()
        .request(Request.Builder().url("https://cdn.test/new.jpg").build())
        .protocol(Protocol.HTTP_1_1)
        .code(code)
        .message("status")
        .body(bytes.toResponseBody(type.toMediaType()))
        .build()

    private fun refresh(
        staleBefore: Long = STALE_BEFORE,
        directory: File = dir,
        fetcher: suspend () -> Response?,
    ): CoverCacheWriter.Cover? =
        runBlocking {
            CoverCacheWriter.refreshedIfStale(gate, mangaId, gate.generation(mangaId), directory.path, staleBefore, backoff, fetcher)
        }

    private fun CoverCacheWriter.Cover?.bytes() = this!!.stream.use { it.readAllBytes() }

    @Test
    fun `a current cover is not refreshed`() {
        cached(modified = STALE_BEFORE + 1)
        assertNull(refresh { error("no fetch for a current cover") })
        assertNull(refresh(staleBefore = 0) { error("no fetch without a URL change") })
    }

    @Test
    fun `nothing cached leaves the ordinary fill to the caller`() {
        assertNull(refresh { error("no fetch") })
    }

    @Test
    fun `a failed refresh keeps and serves the cached cover`() {
        val file = cached()
        val failures =
            listOf<suspend () -> Response?>(
                { throw IOException("connection refused") },
                { response(ByteArray(0), code = 404) },
                { response(ByteArray(0), code = 503) },
                { response("<html>parked</html>".toByteArray(), type = "text/html") },
                { null }, // the source cannot fetch (uninstalled extension)
            )
        for (failure in failures) {
            now += 10 * 60 * 60_000L // past any backoff
            assertArrayEquals(oldCover, refresh(fetcher = failure).bytes(), "the cached cover answers")
            assertTrue(file.isFile)
            assertArrayEquals(oldCover, file.readBytes(), "the cached cover is intact")
            assertEquals(listOf("$mangaId.jpg"), dir.list()!!.toList())
        }
    }

    @Test
    fun `a failing source is not asked again until its backoff ends`() {
        cached()
        var fetches = 0
        val failing: suspend () -> Response? = {
            fetches++
            throw IOException("dead host")
        }
        repeat(3) { assertArrayEquals(oldCover, refresh(fetcher = failing).bytes()) }
        assertEquals(1, fetches, "one attempt, then the cached cover is served without a fetch")

        now += 60_000L
        refresh(fetcher = failing).bytes()
        assertEquals(2, fetches, "retried once the first delay passed")
        now += 60_000L
        refresh(fetcher = failing).bytes()
        assertEquals(2, fetches, "the second delay is twice as long")

        // A newer URL change is tried at once.
        refresh(staleBefore = STALE_BEFORE + 1, fetcher = failing).bytes()
        assertEquals(3, fetches)
    }

    @Test
    fun `a fetched cover replaces the stale one`() {
        cached()
        val served = refresh { response(newCover) }
        assertArrayEquals(newCover, served.bytes())
        assertEquals(listOf("$mangaId.jpg"), dir.list()!!.toList())
        assertArrayEquals(newCover, File(dir, "$mangaId.jpg").readBytes())
        assertTrue(File(dir, "$mangaId.jpg").lastModified() >= STALE_BEFORE, "the new cover is current")
        assertNull(refresh { error("current now: no second fetch") })
    }

    @Test
    fun `a cover in another format replaces the stale one in one step`() {
        cached()
        val pngCover = png(art(seed = 23))
        val (stream, mime) = refresh { response(pngCover, type = "image/png") }!!
        assertArrayEquals(pngCover, stream.use { it.readAllBytes() })
        assertEquals("image/png", mime)
        assertEquals(listOf("$mangaId.png"), dir.list()!!.toList(), "exactly one cover is left")
    }

    @Test
    fun `the same image under the new URL makes the cached cover current`() {
        val file = cached()
        assertArrayEquals(oldCover, refresh { response(oldCover.copyOf()) }.bytes())
        assertTrue(file.lastModified() >= STALE_BEFORE)
        assertNull(refresh { error("current now") })
    }

    @Test
    fun `a refresh overtaken by another URL change answers its request and caches nothing`() {
        val file = cached()
        val served =
            refresh {
                // The cover URL changes again while the refresh is fetching.
                gate.invalidate(mangaId) {}
                response(newCover)
            }
        assertArrayEquals(newCover, served.bytes(), "the request gets the fetched bytes")
        assertArrayEquals(oldCover, file.readBytes(), "the cache keeps the previous cover for the next refresh")
        assertEquals(listOf("$mangaId.jpg"), dir.list()!!.toList())
        assertFalse(file.lastModified() >= STALE_BEFORE, "still stale")
    }

    @Test
    fun `cachedOrFetched refreshes a stale cover and keeps it when the source fails`() {
        cached()
        val (kept, _) =
            runBlocking {
                CoverCacheWriter.cachedOrFetched(gate, mangaId, gate.generation(mangaId), dir.path, staleBefore = STALE_BEFORE + 7) {
                    throw IOException("offline")
                }
            }
        assertArrayEquals(oldCover, kept.use { it.readAllBytes() })
        val (fresh, _) =
            runBlocking {
                CoverCacheWriter.cachedOrFetched(gate, mangaId, gate.generation(mangaId), dir.path, staleBefore = STALE_BEFORE + 8) {
                    response(newCover)
                }
            }
        assertArrayEquals(newCover, fresh.use { it.readAllBytes() })
        assertArrayEquals(newCover, File(dir, "$mangaId.jpg").readBytes())
    }

    @Test
    fun `a stale cover served after a failure carries its date and a fetched one does not`() {
        val file = cached()
        val kept = refresh { throw IOException("offline") }!!
        assertEquals(file.lastModified(), kept.staleModified, "served stale, with the file's own date")
        kept.stream.close()
        val waiting = refresh { error("in backoff: no fetch") }!!
        assertEquals(file.lastModified(), waiting.staleModified, "a cover waiting for its backoff is stale too")
        waiting.stream.close()

        now += 10 * 60 * 60_000L
        val fresh = refresh { response(newCover) }!!
        assertNull(fresh.staleModified)
        fresh.stream.close()
    }

    @Test
    fun `a copy saved with the stale date of its source stays stale`() {
        val library = File(root, "library").apply { mkdirs() }
        val saved =
            CoverCacheWriter.save(
                gate,
                mangaId,
                gate.generation(mangaId),
                library,
                oldCover.inputStream(),
                "image/jpeg",
                lastModified = CoverCacheWriter.STALE_MODIFIED,
            )
        saved.stream.close()
        assertTrue(saved.cached)
        val promoted = File(library, "$mangaId.jpg")
        assertEquals(CoverCacheWriter.STALE_MODIFIED, promoted.lastModified())
        assertArrayEquals(newCover, refresh(directory = library) { response(newCover) }.bytes(), "refreshed like the original")
        assertArrayEquals(newCover, promoted.readBytes())
    }

    @Test
    fun `a superseded cover written in the same second as the URL change is stale`() {
        // Written after the URL change was recorded (the second is truncated), before it committed.
        val file = cached(modified = System.currentTimeMillis())
        val sameSecond = file.lastModified() / 1000 * 1000
        assertNull(refresh(staleBefore = sameSecond) { error("current by its date") })

        CoverCacheWriter.markStale(gate, mangaId, dir.path)

        assertEquals(CoverCacheWriter.STALE_MODIFIED, file.lastModified())
        assertArrayEquals(oldCover, file.readBytes(), "marking stale keeps the bytes")
        assertArrayEquals(newCover, refresh(staleBefore = sameSecond) { response(newCover) }.bytes())
        assertArrayEquals(newCover, file.readBytes())
    }

    @Test
    fun `marking stale touches only the manga's cover files`() {
        val cover = cached(name = "$mangaId.png", modified = STALE_BEFORE + 5_000)
        val other = cached(name = "${mangaId + 1}.jpg", modified = STALE_BEFORE + 5_000)
        val staging = cached(name = "$mangaId.tmp", modified = STALE_BEFORE + 5_000)
        CoverCacheWriter.markStale(gate, mangaId, dir.path)
        CoverCacheWriter.markStale(gate, mangaId, File(root, "missing").path)
        assertEquals(CoverCacheWriter.STALE_MODIFIED, cover.lastModified())
        assertEquals(STALE_BEFORE + 5_000, other.lastModified())
        assertEquals(STALE_BEFORE + 5_000, staging.lastModified())
    }

    @Test
    fun `one backoff covers both caches of a manga`() {
        val library = File(root, "library").apply { mkdirs() }
        cached()
        File(library, "$mangaId.jpg").apply {
            writeBytes(oldCover)
            setLastModified(STALE_BEFORE - 60_000)
        }
        var fetches = 0
        val failing: suspend () -> Response? = {
            fetches++
            throw IOException("dead host")
        }
        refresh(fetcher = failing).bytes()
        refresh(directory = library, fetcher = failing).bytes()
        assertEquals(1, fetches, "a dead source is asked once per window, whichever copy is read")
    }

    @Test
    fun `a full backoff drops expired entries before newer ones`() {
        val small = CoverRefreshBackoff(initialDelayMillis = 1_000, maximumEntries = 2, clock = { now })
        small.failed(1, STALE_BEFORE)
        now += 500
        small.failed(2, STALE_BEFORE)
        now += 600 // manga 1 may retry, manga 2 still waits
        small.failed(3, STALE_BEFORE)
        assertFalse(small.allows(2, STALE_BEFORE), "a waiting entry survives")
        assertFalse(small.allows(3, STALE_BEFORE))
        assertTrue(small.allows(1, STALE_BEFORE))

        // Every entry waiting: the one due soonest makes room.
        small.failed(4, STALE_BEFORE)
        assertTrue(small.allows(2, STALE_BEFORE))
        assertFalse(small.allows(3, STALE_BEFORE))
        assertFalse(small.allows(4, STALE_BEFORE))
    }

    private companion object {
        /** The URL change: an hour ago, so a cover written by the test is current. */
        val STALE_BEFORE = System.currentTimeMillis() - 60 * 60_000L
    }
}
