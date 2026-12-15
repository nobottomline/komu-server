/*
 * Copyright (C) Contributors to the Komu project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */
package app.komu.covers

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import libcore.net.MimeUtils
import okhttp3.Response
import suwayomi.tachidesk.manga.impl.util.storage.ImageResponse
import suwayomi.tachidesk.manga.impl.util.storage.ImageUtil
import java.io.ByteArrayInputStream
import java.io.File
import java.io.FileNotFoundException
import java.io.IOException
import java.io.InputStream
import java.io.SequenceInputStream
import kotlin.coroutines.cancellation.CancellationException

/**
 * The only writer of cover-cache files (ADR-0084 Review 2): the upstream
 * thumbnail fill, its refill with an accepted original and the library
 * thumbnail download all finish through [save], under the manga's
 * [CoverPublicationGate] stripe and only while the generation captured
 * before the fetch began is unchanged. A fetch that a refresh overtook
 * (it read the old cover URL, then the cache was cleared) serves its bytes
 * to its own request and caches nothing, so it can never overwrite the
 * newer cover. `CoverCacheWriterArchitectureTest` fails on any other write
 * into the cover-cache directories.
 *
 * A metadata refresh never deletes a cover (upstream #2417, reconciled):
 * a new cover URL only makes the cached file stale (older than
 * `thumbnailUrlLastFetched`; [markStale] dates it to the epoch so a file
 * written in the same second still counts), and [refreshedIfStale]
 * replaces it once the new image has been fetched, keeping the old one
 * whenever it cannot be.
 */
object CoverCacheWriter {
    private val logger = KotlinLogging.logger {}

    /** Spaces out refreshes of stale covers whose source keeps failing. */
    val refreshBackoff = CoverRefreshBackoff()

    /** One refresh per manga at a time; a request that waited finds the cover current. */
    private val refreshLocks = Array(64) { Mutex() }

    /** Extensions a cached cover can have (upstream `ImageResponse.knownExtensions`). */
    private val coverExtensions = ImageUtil.ImageType.entries.map { it.extension } + listOf("jpeg", "tmp")

    /** The modification time [markStale] gives a superseded cover: older than any `staleBefore`. */
    const val STALE_MODIFIED = 0L

    /**
     * A cover answered from a cache or a fetch. [staleModified] is the
     * cached file's modification time when the copy served is stale (its
     * refresh failed or waits for its backoff), `null` when it is current;
     * a copy promoted to another cache keeps it ([save]'s `lastModified`),
     * so it is still refreshed once its source answers again.
     */
    class Cover(
        val stream: InputStream,
        val mimeType: String,
        val staleModified: Long? = null,
    ) {
        val served: Pair<InputStream, String> get() = stream to mimeType

        operator fun component1() = stream

        operator fun component2() = mimeType
    }

    /**
     * Upstream `ImageResponse.getImageResponse` for a cover: the cached file
     * when there is one (refreshed first when it is older than
     * [staleBefore], see [refreshedIfStale]), otherwise [fetcher]'s answer
     * saved through [save].
     */
    suspend fun cachedOrFetched(
        gate: CoverPublicationGate,
        mangaId: Int,
        generation: CoverPublicationGate.Generation,
        saveDir: String,
        staleBefore: Long = 0L,
        afterLookup: (File) -> Unit = {},
        fetcher: suspend () -> Response,
    ): Cover {
        File(saveDir).mkdirs()
        refreshedIfStale(gate, mangaId, generation, saveDir, staleBefore, fetcher = fetcher)?.let { return it }
        openCached(gate, mangaId, saveDir, afterLookup)?.let { return Cover(it.first, it.second) }
        fetcher().use {
            if (it.code != 200) throw Exception("request error! ${it.code}")
            val saved = save(gate, mangaId, generation, File(saveDir), it.body.byteStream(), it.header("Content-Type"))
            return Cover(saved.stream, saved.mimeType)
        }
    }

    /**
     * The cached cover of [mangaId] in [directory], found and opened under
     * the manga's gate stripe, so a clear (which takes the same lock) cannot
     * remove it in between; an open stream keeps the file's bytes after a
     * later clear. `null` when there is none or it vanished anyway: the
     * caller fetches it, so a missing file never reaches the client
     * (ADR-0084 Review 4). [afterLookup] is a test seam between the lookup
     * and the open.
     */
    fun openCached(
        gate: CoverPublicationGate,
        mangaId: Int,
        directory: String,
        afterLookup: (File) -> Unit = {},
    ): Pair<InputStream, String>? = openCachedFile(gate, mangaId, directory, afterLookup)?.second

    /** [openCached] with the file's modification time, read under the same lock. */
    private fun openCachedFile(
        gate: CoverPublicationGate,
        mangaId: Int,
        directory: String,
        afterLookup: (File) -> Unit = {},
    ): Pair<Long, Pair<InputStream, String>>? =
        gate.withLock(mangaId) {
            val found =
                ImageResponse
                    .findFileNameStartingWith(directory, mangaId.toString())
                    ?.takeUnless { it.endsWith(".tmp") }
                    ?: return@withLock null
            val file = File(found)
            afterLookup(file)
            try {
                val opened = ImageResponse.getCachedImageResponse(found, "$directory/$mangaId")
                file.lastModified() to opened
            } catch (_: FileNotFoundException) {
                null
            }
        }

    /** The cached cover, marked stale ([Cover.staleModified]) when it was written before [staleBefore]. */
    private fun openWithStaleness(
        gate: CoverPublicationGate,
        mangaId: Int,
        directory: String,
        staleBefore: Long,
    ): Cover? =
        openCachedFile(gate, mangaId, directory)?.let { (modified, opened) ->
            Cover(opened.first, opened.second, modified.takeIf { it < staleBefore })
        }

    /**
     * Makes [mangaId]'s cover in [directory] stale whatever its age: its
     * modification time becomes [STALE_MODIFIED], before any `staleBefore`,
     * so a cover written in the same second as the URL change (or between
     * the change and its commit) is refreshed too. Under the gate stripe,
     * like every other change to a cover file; the bytes are untouched.
     */
    fun markStale(
        gate: CoverPublicationGate,
        mangaId: Int,
        directory: String,
    ) {
        gate.withLock(mangaId) {
            val known = coverExtensions.filter { it != "tmp" }.map { File(directory, "$mangaId.$it") }
            val found = ImageResponse.findFileNameStartingWith(directory, mangaId.toString())?.let(::File)
            (known + listOfNotNull(found))
                .filter { it.isFile && !it.name.endsWith(".tmp") }
                .distinct()
                .forEach { it.setLastModified(STALE_MODIFIED) }
        }
    }

    /**
     * Upstream #2417's stale refresh under ADR-0084. When [mangaId]'s cover
     * in [saveDir] was cached before [staleBefore] (epoch milliseconds; the
     * cover URL changed since), fetches the new image and serves it: an
     * identical image makes the cached file current, another one replaces
     * it through [save] (under the gate, at [generation]).
     *
     * The cached cover is never lost to a failed refresh: an error, a
     * non-200 answer, bytes that are not an image, or a [fetcher] that
     * returns `null` (the source cannot fetch, e.g. an uninstalled
     * extension) serve the cached file as it is, and [refreshBackoff]
     * spaces out the next attempts so a dead source is not asked on every
     * request.
     *
     * A stale file served after a failure carries its modification time
     * ([Cover.staleModified]), so a caller that copies it elsewhere keeps
     * it stale.
     *
     * `null` when there is nothing stale to refresh (no cached file, a
     * current one, [staleBefore] `<= 0`) or the cached file vanished: the
     * caller goes on with its ordinary lookup.
     */
    suspend fun refreshedIfStale(
        gate: CoverPublicationGate,
        mangaId: Int,
        generation: CoverPublicationGate.Generation,
        saveDir: String,
        staleBefore: Long,
        backoff: CoverRefreshBackoff = refreshBackoff,
        fetcher: suspend () -> Response?,
    ): Cover? {
        if (staleBefore <= 0L) return null
        val directory = File(saveDir)
        if (staleCover(directory, mangaId, staleBefore) == null) return null
        return refreshLocks[Math.floorMod(mangaId, refreshLocks.size)].withLock {
            // A request that held the lock may have refreshed it meanwhile.
            val stale = staleCover(directory, mangaId, staleBefore) ?: return@withLock null
            if (!backoff.allows(mangaId, staleBefore)) return@withLock openWithStaleness(gate, mangaId, saveDir, staleBefore)
            val refreshed =
                try {
                    refresh(gate, mangaId, generation, directory, stale, fetcher)
                } catch (error: CancellationException) {
                    throw error
                } catch (error: Exception) {
                    // No message: it may carry the cover URL.
                    logger.info { "Stale cover of manga $mangaId kept, refresh failed (${error.javaClass.simpleName})" }
                    null
                }
            if (refreshed != null) {
                backoff.succeeded(mangaId)
                Cover(refreshed.first, refreshed.second)
            } else {
                backoff.failed(mangaId, staleBefore)
                openWithStaleness(gate, mangaId, saveDir, staleBefore)
            }
        }
    }

    private fun staleCover(
        directory: File,
        mangaId: Int,
        staleBefore: Long,
    ): File? =
        ImageResponse
            .findFileNameStartingWith(directory.path, mangaId.toString())
            ?.takeUnless { it.endsWith(".tmp") }
            ?.let(::File)
            ?.takeIf { it.isFile && it.lastModified() < staleBefore }

    private suspend fun refresh(
        gate: CoverPublicationGate,
        mangaId: Int,
        generation: CoverPublicationGate.Generation,
        directory: File,
        stale: File,
        fetcher: suspend () -> Response?,
    ): Pair<InputStream, String>? {
        val response = fetcher() ?: return null
        response.use {
            if (it.code != 200) throw IOException("request error! ${it.code}")
            val body = it.body.byteStream()
            val head = body.readNBytes(MEMORY_LIMIT_BYTES + 1)
            // A parked domain or an error page answering 200 never replaces a cover.
            val type = ImageUtil.findImageType { head.inputStream() } ?: throw IOException("not an image")
            val identical =
                head.size <= MEMORY_LIMIT_BYTES &&
                    stale.length() == head.size.toLong() &&
                    runCatching { stale.readBytes() }.getOrNull()?.contentEquals(head) == true
            if (identical) {
                // The same picture under the new URL: the cached file is current again.
                gate.publishIfCurrent(mangaId, generation) { stale.setLastModified(System.currentTimeMillis()) }
                return ByteArrayInputStream(head) to type.mime
            }
            return save(gate, mangaId, generation, directory, SequenceInputStream(head.inputStream(), body), it.header("Content-Type"))
                .served
        }
    }

    /**
     * What [save] did: the stream to serve to the request that fetched the
     * image and its MIME type (the cached file when it was written, the
     * fetched bytes otherwise), and whether the cache now holds them.
     */
    class Saved(
        val stream: InputStream,
        val mimeType: String,
        val cached: Boolean,
    ) {
        val served: Pair<InputStream, String> get() = stream to mimeType
    }

    /** Fetched covers up to this size are kept in memory for their request. */
    const val MEMORY_LIMIT_BYTES = FullSizeCoverService.MAXIMUM_ORIGINAL_BYTES

    /**
     * Writes [image] as `<directory>/<mangaId>.<type>` when the manga is
     * still at [generation]; the stream to serve and its MIME type either
     * way (ADR-0084 Review 3: a caller never looks the file up again, it may
     * not exist). The name follows the bytes (upstream `saveImage`), so a
     * 2418 reader that picks the type by extension stays right.
     *
     * The request keeps its own bytes whatever happens to the cache
     * (ADR-0084 Reviews 5-6): up to [memoryLimit] they are held in memory; a
     * larger image is served through the descriptor its [CoverStaging.Lease]
     * opened when the staging file was created. The staging file lives
     * outside every cache directory, so a whole-cache clear never deletes
     * it, and it is registered as live for the whole request, so no orphan
     * sweep deletes it either, however long the request is suspended. If it
     * vanishes anyway, nothing is cached and the request still gets its
     * bytes. [afterStaging] is a test seam after the write.
     *
     * A cover cached under another extension (a refresh that changed the
     * format) is removed in the same locked step, so a lookup finds exactly
     * one cover: the old one before, the new one after.
     *
     * [lastModified], when given, dates the published file (a stale copy
     * promoted from the other cache stays stale, see [Cover.staleModified]).
     */
    fun save(
        gate: CoverPublicationGate,
        mangaId: Int,
        generation: CoverPublicationGate.Generation,
        directory: File,
        image: InputStream,
        mimeType: String?,
        memoryLimit: Int = MEMORY_LIMIT_BYTES,
        lastModified: Long? = null,
        afterStaging: (File) -> Unit = {},
    ): Saved {
        CoverStaging.stage(directory, mangaId).use { lease ->
            val head =
                image.use { input ->
                    input.readNBytes(memoryLimit + 1).also { head ->
                        lease.write(head)
                        if (head.size > memoryLimit) lease.append(input)
                    }
                }
            val inMemory = head.size <= memoryLimit
            afterStaging(lease.file)
            val declared = mimeType?.takeIf { it.startsWith("image/") }?.lowercase()
            val type = ImageUtil.findImageType { head.inputStream() } ?: ImageUtil.ImageType.entries.find { it.mime == declared }
            val extension = type?.extension ?: declared?.let { MimeUtils.guessExtensionFromMimeType(it) } ?: "jpg"
            val mime = type?.mime ?: declared ?: "image/jpeg"
            val target = File(directory, "$mangaId.$extension")
            var moved = false
            gate.publishIfCurrent(mangaId, generation) {
                try {
                    directory.mkdirs()
                    lease.moveTo(target)
                    moved = true
                    lastModified?.let(target::setLastModified)
                    removeOtherFormats(directory, mangaId, target)
                } catch (_: IOException) {
                    // The staging file vanished: nothing is cached, the request keeps its bytes.
                }
            }
            val served = if (inMemory) ByteArrayInputStream(head) else lease.reader()
            return Saved(served, mime, moved)
        }
    }

    private fun removeOtherFormats(
        directory: File,
        mangaId: Int,
        kept: File,
    ) {
        for (extension in coverExtensions) {
            val other = File(directory, "$mangaId.$extension")
            if (other.name != kept.name && other.isFile) other.delete()
        }
    }
}
