package suwayomi.tachidesk.manga.impl

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import app.komu.covers.CoverCacheWriter
import app.komu.covers.CoverPublicationGate
import app.komu.covers.FullSizeCovers
import eu.kanade.tachiyomi.network.GET
import eu.kanade.tachiyomi.network.HttpException
import eu.kanade.tachiyomi.network.NetworkHelper
import eu.kanade.tachiyomi.network.awaitSuccess
import eu.kanade.tachiyomi.network.interceptor.withoutCallOwner
import eu.kanade.tachiyomi.source.Source
import eu.kanade.tachiyomi.source.local.LocalSource
import eu.kanade.tachiyomi.source.model.SChapter
import eu.kanade.tachiyomi.source.model.SManga
import eu.kanade.tachiyomi.source.model.SMangaUpdate
import eu.kanade.tachiyomi.source.model.UpdateStrategy
import eu.kanade.tachiyomi.source.online.HttpSource
import io.github.oshai.kotlinlogging.KLogger
import io.github.oshai.kotlinlogging.KotlinLogging
import io.github.reactivecircus.cache4k.Cache
import io.javalin.http.HttpStatus
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import okhttp3.CacheControl
import okhttp3.Response
import org.jetbrains.exposed.v1.core.ResultRow
import org.jetbrains.exposed.v1.core.SortOrder
import org.jetbrains.exposed.v1.core.Transaction
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.dao.id.EntityID
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.core.statements.BatchUpdateStatement
import org.jetbrains.exposed.v1.core.statements.StatementInterceptor
import org.jetbrains.exposed.v1.jdbc.batchInsert
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.statements.toExecutable
import org.jetbrains.exposed.v1.jdbc.transactions.TransactionManager
import org.jetbrains.exposed.v1.jdbc.transactions.suspendTransaction
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import suwayomi.tachidesk.manga.impl.util.network.await
import suwayomi.tachidesk.manga.impl.util.source.GetSource.getSourceOrNull
import suwayomi.tachidesk.manga.impl.util.source.GetSource.getSourceOrStub
import suwayomi.tachidesk.manga.impl.util.source.StubSource
import suwayomi.tachidesk.manga.impl.util.storage.ImageResponse.clearCachedImage
import suwayomi.tachidesk.manga.impl.util.storage.ImageUtil
import suwayomi.tachidesk.manga.impl.util.updateMangaDownloadDir
import suwayomi.tachidesk.manga.model.dataclass.ChapterDataClass
import suwayomi.tachidesk.manga.model.dataclass.IncludeOrExclude
import suwayomi.tachidesk.manga.model.dataclass.MangaDataClass
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.MangaMetaTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.toDataClass
import suwayomi.tachidesk.server.ApplicationDirs
import uy.kohesive.injekt.injectLazy
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.time.Instant
import kotlin.time.Duration.Companion.minutes

private val logger = KotlinLogging.logger { }

object Manga {
    val mangaInfoMutex: Cache<Int, Mutex> =
        Cache
            .Builder<Int, Mutex>()
            .expireAfterAccess(10.minutes)
            .build()

    suspend fun getManga(
        mangaId: Int,
        onlineFetch: Boolean = false,
    ): MangaDataClass {
        var mangaEntry = transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }

        return if (!onlineFetch && mangaEntry[MangaTable.initialized]) {
            MangaTable.toDataClass(mangaEntry)
        } else { // initialize manga
            updateMangaAndChapters(mangaId, updateChapters = false)

            mangaEntry = transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }

            MangaTable.toDataClass(mangaEntry).copy(freshData = true)
        }
    }

    suspend fun fetchMangaAndChapters(
        mangaEntry: ResultRow,
        source: Source,
        fetchDetails: Boolean,
        fetchChapters: Boolean,
    ): SMangaUpdate {
        val sManga =
            SManga.create().apply {
                url = mangaEntry[MangaTable.url]
                title = mangaEntry[MangaTable.title]
                thumbnail_url = mangaEntry[MangaTable.thumbnail_url]
                artist = mangaEntry[MangaTable.artist]
                author = mangaEntry[MangaTable.author]
                description = mangaEntry[MangaTable.description]
                genre = mangaEntry[MangaTable.genre]
                status = mangaEntry[MangaTable.status]
                update_strategy = UpdateStrategy.valueOf(mangaEntry[MangaTable.updateStrategy])
                memo = mangaEntry[MangaTable.memo]
                initialized = mangaEntry[MangaTable.initialized]
            }
        // Komu: a stopped update ends between rows, and before the source call.
        val job = currentCoroutineContext().job
        val sChapters =
            transaction {
                ChapterTable
                    .selectAll()
                    .where { ChapterTable.manga eq mangaEntry[MangaTable.id] }
                    .orderBy(ChapterTable.sourceOrder to SortOrder.DESC)
                    .map {
                        job.ensureActive()
                        SChapter.create().apply {
                            url = it[ChapterTable.url]
                            name = it[ChapterTable.name]
                            chapter_number = it[ChapterTable.chapter_number]
                            scanlator = it[ChapterTable.scanlator]
                            date_upload = it[ChapterTable.date_upload]
                            memo = it[ChapterTable.memo]
                        }
                    }
            }

        job.ensureActive()
        return source.getMangaUpdate(
            sManga,
            sChapters,
            fetchDetails = fetchDetails,
            fetchChapters = fetchChapters,
        )
    }

    suspend fun fetchManga(mangaId: Int): SManga? {
        return mangaInfoMutex.get(mangaId) { Mutex() }.withLock {
            val mangaEntry =
                transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }
            val source = getSourceOrNull(mangaEntry[MangaTable.sourceReference]) ?: return null
            val sManga =
                fetchMangaAndChapters(
                    mangaEntry,
                    source,
                    fetchDetails = true,
                    fetchChapters = false,
                ).manga

            updateMangaDatabase(mangaEntry, source, sManga)
        }
    }

    suspend fun updateMangaAndChapters(
        mangaId: Int,
        updateManga: Boolean = true,
        updateChapters: Boolean = true,
    ) {
        mangaInfoMutex.get(mangaId) { Mutex() }.withLock {
            var mangaEntry =
                transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }
            val source =
                getSourceOrNull(mangaEntry[MangaTable.sourceReference])
                    ?: throw NullPointerException("Missing source ${mangaEntry[MangaTable.sourceReference]}")
            val mangaUpdate =
                fetchMangaAndChapters(
                    mangaEntry,
                    source,
                    fetchDetails = updateManga,
                    fetchChapters = updateChapters,
                )

            if (updateManga) {
                updateMangaDatabase(mangaEntry, source, mangaUpdate.manga)
                mangaEntry =
                    transaction {
                        MangaTable.selectAll().where { MangaTable.id eq mangaId }.first()
                    }
            }
            if (updateChapters) {
                Chapter.updateChapterListDatabase(mangaEntry, mangaUpdate.chapters, source)
            }
        }
    }

    /**
     * Komu: the write runs to its end once started. A cancellation that
     * arrives meanwhile (a stopped library update) takes effect after it, so
     * a download folder renamed for a new title is never left behind by a
     * rolled-back row. Extension code (`getMangaUrl`, the source's name)
     * runs before it, and a cancellation that came first skips the write.
     */
    suspend fun updateMangaDatabase(
        mangaEntry: ResultRow,
        source: Source,
        sManga: SManga,
    ): SManga {
        val currentTitle = mangaEntry[MangaTable.title]
        val remoteTitle =
            try {
                sManga.title
            } catch (_: UninitializedPropertyAccessException) {
                ""
            }
        val realUrl =
            runCatching {
                (source as? HttpSource)?.getMangaUrl(
                    SManga.create().apply {
                        url = mangaEntry[MangaTable.url]
                        title = remoteTitle.ifEmpty { currentTitle }
                        thumbnail_url = mangaEntry[MangaTable.thumbnail_url]
                        artist = sManga.artist ?: mangaEntry[MangaTable.artist]
                        author = sManga.author ?: mangaEntry[MangaTable.author]
                        description = sManga.description ?: mangaEntry[MangaTable.description]
                        genre = sManga.genre ?: mangaEntry[MangaTable.genre]
                        status = sManga.status
                        update_strategy = sManga.update_strategy
                        memo = sManga.memo
                    },
                )
            }.getOrNull()
        // Only a renamed title moves its download folder, which needs the source's name.
        val hasChangedTitle = remoteTitle.isNotEmpty() && remoteTitle != currentTitle
        val sourceName = if (hasChangedTitle) source.toString() else ""
        // Every field the write needs is read here: a source's getters are extension code too.
        val fields =
            SManga.create().apply {
                artist = sManga.artist
                author = sManga.author
                description = sManga.description
                genre = sManga.genre
                status = sManga.status
                thumbnail_url = sManga.thumbnail_url
                update_strategy = sManga.update_strategy
                memo = sManga.memo
            }
        currentCoroutineContext().ensureActive()
        withContext(NonCancellable + withoutCallOwner()) { writeMangaDatabase(mangaEntry, sourceName, fields, remoteTitle, realUrl) }
        return sManga
    }

    private suspend fun writeMangaDatabase(
        mangaEntry: ResultRow,
        sourceName: String,
        sManga: SManga,
        remoteTitle: String,
        realUrl: String?,
    ) {
        suspendTransaction {
            val mangaId = mangaEntry[MangaTable.id].value
            val currentTitle = mangaEntry[MangaTable.title]

            val hasChangedTitle = remoteTitle.isNotEmpty() && remoteTitle != currentTitle
            val canUpdateTitle =
                hasChangedTitle &&
                    updateMangaDownloadDir(mangaId, currentTitle, sourceName, remoteTitle)
            // The stored URL, not the caller's snapshot: another refresh may have written it since.
            val storedThumbnailUrl =
                MangaTable
                    .select(MangaTable.thumbnail_url)
                    .where { MangaTable.id eq mangaId }
                    .firstOrNull()
                    ?.get(MangaTable.thumbnail_url)
            val thumbnailUrlChanged = !sManga.thumbnail_url.isNullOrEmpty() && sManga.thumbnail_url != storedThumbnailUrl

            MangaTable.update({ MangaTable.id eq mangaEntry[MangaTable.id] }) {
                if (canUpdateTitle) {
                    it[MangaTable.title] = remoteTitle
                }
                it[MangaTable.initialized] = true

                it[MangaTable.artist] = sManga.artist ?: mangaEntry[MangaTable.artist]
                it[MangaTable.author] = sManga.author ?: mangaEntry[MangaTable.author]
                it[MangaTable.description] = sManga.description
                    ?: mangaEntry[MangaTable.description]
                it[MangaTable.genre] = sManga.genre ?: mangaEntry[MangaTable.genre]
                it[MangaTable.status] = sManga.status
                // Komu (upstream #2417 under ADR-0084): the cached cover is
                // never deleted here. A new URL makes it stale and it is
                // replaced on its next request once the new image has been
                // fetched; an unchanged or missing URL leaves it as it is.
                if (thumbnailUrlChanged) {
                    it[MangaTable.thumbnail_url] = sManga.thumbnail_url
                    it[MangaTable.thumbnailUrlLastFetched] = Instant.now().epochSecond
                }

                it[MangaTable.realUrl] = realUrl

                it[MangaTable.lastFetchedAt] = Instant.now().epochSecond

                it[MangaTable.updateStrategy] = sManga.update_strategy.name
                it[MangaTable.memo] = sManga.memo
            }
            if (thumbnailUrlChanged) supersedeThumbnail(mangaId)
        }
    }

    suspend fun getMangaFull(
        mangaId: Int,
        onlineFetch: Boolean = false,
    ): MangaDataClass {
        val mangaDaaClass = getManga(mangaId, onlineFetch)

        return transaction {
            val unreadCount =
                ChapterTable
                    .selectAll()
                    .where { (ChapterTable.manga eq mangaId) and (ChapterTable.isRead eq false) }
                    .count()

            val downloadCount =
                ChapterTable
                    .selectAll()
                    .where { (ChapterTable.manga eq mangaId) and (ChapterTable.isDownloaded eq true) }
                    .count()

            val chapterCount =
                ChapterTable
                    .selectAll()
                    .where { (ChapterTable.manga eq mangaId) }
                    .count()

            val lastChapterRead =
                ChapterTable
                    .selectAll()
                    .where { (ChapterTable.manga eq mangaId) }
                    .orderBy(ChapterTable.sourceOrder to SortOrder.DESC)
                    .firstOrNull { it[ChapterTable.isRead] }

            mangaDaaClass.copy(
                unreadCount = unreadCount,
                downloadCount = downloadCount,
                chapterCount = chapterCount,
                lastChapterRead = lastChapterRead?.let { ChapterTable.toDataClass(it) },
            )
        }
    }

    fun getMangaMetaMap(mangaId: Int): Map<String, String> =
        transaction {
            MangaMetaTable
                .selectAll()
                .where { MangaMetaTable.ref eq mangaId }
                .associate { it[MangaMetaTable.key] to it[MangaMetaTable.value] }
        }

    fun modifyMangaMeta(
        mangaId: Int,
        key: String,
        value: String,
    ) {
        modifyMangasMetas(mapOf(mangaId to mapOf(key to value)))
    }

    fun modifyMangasMetas(metaByMangaId: Map<Int, Map<String, String>>) {
        transaction {
            val mangaIds = metaByMangaId.keys
            val metaKeys = metaByMangaId.flatMap { it.value.keys }

            val dbMetaByMangaId =
                MangaMetaTable
                    .selectAll()
                    .where { (MangaMetaTable.ref inList mangaIds) and (MangaMetaTable.key inList metaKeys) }
                    .groupBy { it[MangaMetaTable.ref].value }

            val existingMetaByMetaId =
                mangaIds.flatMap { mangaId ->
                    val metaByKey = dbMetaByMangaId[mangaId].orEmpty().associateBy { it[MangaMetaTable.key] }
                    val existingMetas = metaByMangaId[mangaId].orEmpty().filter { (key) -> key in metaByKey.keys }

                    existingMetas.map { entry ->
                        val metaId = metaByKey[entry.key]!![MangaMetaTable.id].value

                        metaId to entry
                    }
                }

            val newMetaByMangaId =
                mangaIds.flatMap { mangaId ->
                    val metaByKey = dbMetaByMangaId[mangaId].orEmpty().associateBy { it[MangaMetaTable.key] }

                    metaByMangaId[mangaId]
                        .orEmpty()
                        .filter { entry -> entry.key !in metaByKey.keys }
                        .map { entry -> mangaId to entry }
                }

            if (existingMetaByMetaId.isNotEmpty()) {
                BatchUpdateStatement(MangaMetaTable)
                    .apply {
                        existingMetaByMetaId.forEach { (metaId, entry) ->
                            addBatch(EntityID(metaId, MangaMetaTable))
                            this[MangaMetaTable.value] = entry.value
                        }
                    }.toExecutable()
                    .execute(this@transaction)
            }

            if (newMetaByMangaId.isNotEmpty()) {
                MangaMetaTable.batchInsert(newMetaByMangaId) { (mangaId, entry) ->
                    this[MangaMetaTable.ref] = EntityID(mangaId, MangaTable)
                    this[MangaMetaTable.key] = entry.key
                    this[MangaMetaTable.value] = entry.value
                }
            }
        }
    }

    private suspend fun fetchThumbnailUrl(mangaId: Int): String? {
        getManga(mangaId, true)
        return transaction {
            MangaTable.selectAll().where { MangaTable.id eq mangaId }.first()
        }[MangaTable.thumbnail_url]
    }

    private val applicationDirs: ApplicationDirs by injectLazy()
    private val network: NetworkHelper by injectLazy()

    private suspend fun fetchHttpSourceMangaThumbnail(
        source: HttpSource,
        mangaEntry: ResultRow,
        refreshUrl: Boolean = false,
    ): Response {
        val mangaId = mangaEntry[MangaTable.id].value

        val requiresInitialization = mangaEntry[MangaTable.thumbnail_url] == null && !mangaEntry[MangaTable.initialized]
        val refreshThumbnailUrl = refreshUrl || requiresInitialization

        val thumbnailUrl =
            if (refreshThumbnailUrl) {
                fetchThumbnailUrl(mangaId)
            } else {
                mangaEntry[MangaTable.thumbnail_url]
            } ?: throw NullPointerException("No thumbnail found")

        // Komu (ADR-0084): a cover whose original was already verified
        // refills a cleared cache with that original; otherwise unchanged.
        FullSizeCovers.originalResponse(source, thumbnailUrl)?.let { return it }

        return try {
            source.client
                .newCall(
                    GET(thumbnailUrl, source.headers, cache = CacheControl.FORCE_NETWORK),
                ).awaitSuccess()
        } catch (e: HttpException) {
            val tryToRefreshUrl =
                !refreshUrl &&
                    listOf(
                        HttpStatus.GONE.code,
                        HttpStatus.MOVED_PERMANENTLY.code,
                        HttpStatus.NOT_FOUND.code,
                        523, // (Cloudflare) Origin Is Unreachable
                        522, // (Cloudflare) Connection timed out
                    ).contains(e.code)
            if (!tryToRefreshUrl) {
                throw e
            }

            fetchHttpSourceMangaThumbnail(source, mangaEntry, refreshUrl = true)
        }
    }

    suspend fun fetchMangaThumbnail(
        mangaId: Int,
        // Komu (ADR-0084): captured before the cover URL is read, so a refresh
        // that overtakes this fetch keeps it from writing the cache.
        generation: CoverPublicationGate.Generation = FullSizeCovers.publication.generation(mangaId),
    ): Pair<InputStream, String> = fetchMangaThumbnailCover(mangaId, generation).served

    /**
     * Komu: [fetchMangaThumbnail] with the staleness of the copy it served
     * (`CoverCacheWriter.Cover.staleModified`), so the library download
     * that promotes a stale temporary copy keeps it stale.
     */
    suspend fun fetchMangaThumbnailCover(
        mangaId: Int,
        generation: CoverPublicationGate.Generation = FullSizeCovers.publication.generation(mangaId),
    ): CoverCacheWriter.Cover {
        val cacheSaveDir = applicationDirs.tempThumbnailCacheRoot

        val mangaEntry = transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }
        val sourceId = mangaEntry[MangaTable.sourceReference]

        return when (val source = getSourceOrStub(sourceId)) {
            is HttpSource -> {
                CoverCacheWriter.cachedOrFetched(
                    FullSizeCovers.publication,
                    mangaId,
                    generation,
                    cacheSaveDir,
                    staleBefore = thumbnailStaleBefore(mangaEntry),
                ) {
                    fetchHttpSourceMangaThumbnail(source, mangaEntry)
                }
            }

            is LocalSource -> {
                val imageFile =
                    mangaEntry[MangaTable.thumbnail_url]?.let {
                        val file = File(it)
                        if (file.exists()) {
                            file
                        } else {
                            null
                        }
                    } ?: throw IOException("Thumbnail does not exist")
                val contentType =
                    ImageUtil.findImageType { imageFile.inputStream() }?.mime
                        ?: "image/jpeg"
                CoverCacheWriter.Cover(imageFile.inputStream(), contentType)
            }

            // Komu: a current cached cover of an uninstalled source is served
            // without a request. A stale one (a restored backup brought a new
            // URL) is refreshed like any other and kept when that fails.
            is StubSource -> {
                CoverCacheWriter.cachedOrFetched(
                    FullSizeCovers.publication,
                    mangaId,
                    generation,
                    cacheSaveDir,
                    staleBefore = thumbnailStaleBefore(mangaEntry),
                ) {
                    fetchStubSourceMangaThumbnail(mangaEntry)
                }
            }

            else -> {
                throw IllegalArgumentException("Unknown source")
            }
        }
    }

    suspend fun getMangaThumbnail(mangaId: Int): Pair<InputStream, String> {
        val mangaEntry = transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }

        if (mangaEntry[MangaTable.inLibrary] && mangaEntry[MangaTable.sourceReference] != LocalSource.ID) {
            // Komu (ADR-0084 Review 3): the cached library cover or, when it is
            // missing, the downloaded bytes, which answer this request even
            // when a refresh kept them out of the cache (no second lookup).
            // A stale cover is refreshed first and kept when that fails.
            return ThumbnailDownloadHelper.getOrDownloadImage(mangaId, thumbnailStaleBefore(mangaEntry))
        }

        return fetchMangaThumbnail(mangaId)
    }

    /**
     * Komu (upstream #2417): a cached cover written before this instant
     * (epoch milliseconds) predates the manga's current cover URL.
     */
    private fun thumbnailStaleBefore(mangaEntry: ResultRow): Long = mangaEntry[MangaTable.thumbnailUrlLastFetched] * 1000

    /**
     * Upstream's cache-miss fetch for a source whose extension is not
     * installed: the stored URL with the shared client, no source headers.
     */
    private suspend fun fetchStubSourceMangaThumbnail(mangaEntry: ResultRow): Response {
        val thumbnailUrl =
            mangaEntry[MangaTable.thumbnail_url]
                ?: throw NullPointerException("No thumbnail found")
        return network.client
            .newCall(
                GET(thumbnailUrl, cache = CacheControl.FORCE_NETWORK),
            ).await()
    }

    /**
     * Komu (upstream #2417): the source's answer for the manga's cover, to
     * refresh a stale cached copy: the installed source's request, or for
     * an uninstalled extension the same request as a cache miss. `null`
     * for a local manga, whose cover is never cached.
     */
    suspend fun fetchSourceThumbnailResponse(mangaId: Int): Response? {
        val mangaEntry = transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }
        return when (val source = getSourceOrStub(mangaEntry[MangaTable.sourceReference])) {
            is HttpSource -> fetchHttpSourceMangaThumbnail(source, mangaEntry)
            is StubSource -> fetchStubSourceMangaThumbnail(mangaEntry)
            else -> null
        }
    }

    /**
     * Komu (upstream #2417 under ADR-0084): the cover URL changed. Nothing
     * is deleted, the cached cover stays until its replacement has been
     * fetched. Under the gate, the generation moves on, so a verification
     * or fetch that read the previous URL cannot publish over it, and both
     * cached copies are marked stale (`CoverCacheWriter.markStale`), so
     * they are refreshed even when written in the same second as the
     * change. The refresh backoff of the previous URL is dropped: the new
     * one is tried at once. Inside a transaction all of it runs again after
     * commit, when the new URL becomes visible: a fetch that read the old
     * URL and published in between leaves a stale file, never a current one.
     */
    fun supersedeThumbnail(mangaId: Int) {
        val supersede = {
            FullSizeCovers.invalidate(mangaId) {
                CoverCacheWriter.markStale(FullSizeCovers.publication, mangaId, applicationDirs.tempThumbnailCacheRoot)
                CoverCacheWriter.markStale(FullSizeCovers.publication, mangaId, applicationDirs.thumbnailDownloadsRoot)
            }
            CoverCacheWriter.refreshBackoff.succeeded(mangaId)
        }
        supersede()
        TransactionManager.currentOrNull()?.registerInterceptor(
            object : StatementInterceptor {
                override fun afterCommit(transaction: Transaction) = supersede()
            },
        )
    }

    fun clearThumbnail(mangaId: Int) {
        val fileName = mangaId.toString()

        // Komu (ADR-0084): serialised with every cover-cache write, so a
        // verification or fetch that started before this clear cannot write
        // over it. Inside a transaction the new cover URL is visible to others
        // only after commit, so the clear runs again then: a fetch that read
        // the old URL in between cannot leave its cover behind.
        val clear = {
            FullSizeCovers.invalidate(mangaId) {
                clearCachedImage(applicationDirs.tempThumbnailCacheRoot, fileName)
                clearCachedImage(applicationDirs.thumbnailDownloadsRoot, fileName)
            }
        }
        clear()
        TransactionManager.currentOrNull()?.registerInterceptor(
            object : StatementInterceptor {
                override fun afterCommit(transaction: Transaction) = clear()
            },
        )
    }

    fun getLatestChapter(mangaId: Int): ChapterDataClass? =
        transaction {
            ChapterTable.selectAll().where { ChapterTable.manga eq mangaId }.maxByOrNull { it[ChapterTable.sourceOrder] }
        }?.let { ChapterTable.toDataClass(it) }

    fun getUnreadChapters(mangaId: Int): List<ChapterDataClass> =
        transaction {
            ChapterTable
                .selectAll()
                .where { (ChapterTable.manga eq mangaId) and (ChapterTable.isRead eq false) }
                .orderBy(ChapterTable.sourceOrder to SortOrder.DESC)
                .map { ChapterTable.toDataClass(it) }
        }

    fun isInIncludedDownloadCategory(
        logContext: KLogger = logger,
        mangaId: Int,
    ): Boolean {
        val log = KotlinLogging.logger("${logContext.name}::isInExcludedDownloadCategory($mangaId)")

        // Verify the manga is configured to be downloaded based on it's categories.
        var mangaCategories = CategoryManga.getMangaCategories(mangaId).toSet()
        // if the manga has no categories, then it's implicitly in the default category
        if (mangaCategories.isEmpty()) {
            val defaultCategory = Category.getCategoryById(Category.DEFAULT_CATEGORY_ID)!!
            mangaCategories = setOf(defaultCategory)
        }

        val downloadCategoriesMap = Category.getCategoryList().groupBy { it.includeInDownload }
        val unsetCategories = downloadCategoriesMap[IncludeOrExclude.UNSET].orEmpty()
        // We only download if it's in the include list, and not in the exclude list.
        // Use the unset categories as the included categories if the included categories is
        // empty
        val includedCategories = downloadCategoriesMap[IncludeOrExclude.INCLUDE].orEmpty().ifEmpty { unsetCategories }
        val excludedCategories = downloadCategoriesMap[IncludeOrExclude.EXCLUDE].orEmpty()
        // Only download manga that aren't in any excluded categories
        val mangaExcludeCategories = mangaCategories.intersect(excludedCategories.toSet())
        if (mangaExcludeCategories.isNotEmpty()) {
            log.debug { "download excluded by categories: '${mangaExcludeCategories.joinToString("', '") { it.name }}'" }
            return false
        }
        val mangaDownloadCategories = mangaCategories.intersect(includedCategories.toSet())
        if (mangaDownloadCategories.isNotEmpty()) {
            log.debug { "download inluded by categories: '${mangaDownloadCategories.joinToString("', '") { it.name }}'" }
        } else {
            log.debug { "skipping download due to download categories configuration" }
            return false
        }

        return true
    }
}
