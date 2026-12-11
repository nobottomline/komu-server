package suwayomi.tachidesk.manga.impl

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import eu.kanade.tachiyomi.network.interceptor.withoutCallOwner
import eu.kanade.tachiyomi.source.Source
import eu.kanade.tachiyomi.source.model.SChapter
import eu.kanade.tachiyomi.source.model.SManga
import eu.kanade.tachiyomi.source.model.UpdateStrategy
import eu.kanade.tachiyomi.source.online.HttpSource
import eu.kanade.tachiyomi.util.chapter.ChapterRecognition
import eu.kanade.tachiyomi.util.chapter.ChapterSanitizer.sanitize
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import org.jetbrains.exposed.v1.core.AbstractQuery
import org.jetbrains.exposed.v1.core.ResultRow
import org.jetbrains.exposed.v1.core.SortOrder
import org.jetbrains.exposed.v1.core.alias
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.dao.id.EntityID
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.exists
import org.jetbrains.exposed.v1.core.greater
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.core.inSubQuery
import org.jetbrains.exposed.v1.core.less
import org.jetbrains.exposed.v1.core.lessEq
import org.jetbrains.exposed.v1.core.statements.BatchUpdateStatement
import org.jetbrains.exposed.v1.jdbc.UnionAll
import org.jetbrains.exposed.v1.jdbc.andWhere
import org.jetbrains.exposed.v1.jdbc.batchInsert
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.statements.toExecutable
import org.jetbrains.exposed.v1.jdbc.transactions.suspendTransaction
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import suwayomi.tachidesk.manga.impl.download.DownloadManager
import suwayomi.tachidesk.manga.impl.download.DownloadManager.EnqueueInput
import suwayomi.tachidesk.manga.impl.track.Track
import suwayomi.tachidesk.manga.impl.util.mangaDirName
import suwayomi.tachidesk.manga.impl.util.updateChapterDownloadDir
import suwayomi.tachidesk.manga.model.dataclass.ChapterDataClass
import suwayomi.tachidesk.manga.model.dataclass.MangaChapterDataClass
import suwayomi.tachidesk.manga.model.dataclass.PAGINATION_FACTOR
import suwayomi.tachidesk.manga.model.dataclass.RecentChaptersPage
import suwayomi.tachidesk.manga.model.table.ChapterMetaTable
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.PageTable
import suwayomi.tachidesk.manga.model.table.toDataClass
import suwayomi.tachidesk.server.serverConfig
import java.time.Instant
import java.util.TreeSet

private fun List<ChapterDataClass>.removeDuplicates(currentChapter: ChapterDataClass): List<ChapterDataClass> =
    groupBy { it.chapterNumber }
        .map { (_, chapters) ->
            chapters.find { it.id == currentChapter.id }
                ?: chapters.find { it.scanlator == currentChapter.scanlator }
                ?: chapters.first()
        }

object Chapter {
    private val logger = KotlinLogging.logger { }

    /** Test seam: runs inside the chapter list commit's protected section, before it writes. */
    internal var whileCommitting: (suspend () -> Unit)? = null

    /** get chapter list when showing a manga */
    suspend fun getChapterList(
        mangaId: Int,
        onlineFetch: Boolean = false,
    ): List<ChapterDataClass> =
        if (onlineFetch) {
            getSourceChapters(mangaId)
        } else {
            transaction {
                ChapterTable
                    .selectAll()
                    .where { ChapterTable.manga eq mangaId }
                    .orderBy(ChapterTable.sourceOrder to SortOrder.DESC)
                    .map {
                        ChapterTable.toDataClass(it)
                    }
            }.ifEmpty {
                getSourceChapters(mangaId)
            }
        }

    fun getCountOfMangaChapters(mangaId: Int): Int =
        transaction {
            ChapterTable
                .selectAll()
                .where { ChapterTable.manga eq mangaId }
                .count()
                .toInt()
        }

    private suspend fun getSourceChapters(mangaId: Int): List<ChapterDataClass> {
        Manga.updateMangaAndChapters(
            mangaId,
            updateManga = false,
            updateChapters = true,
        )

        return transaction {
            ChapterTable
                .selectAll()
                .where { ChapterTable.manga eq mangaId }
                .orderBy(ChapterTable.sourceOrder to SortOrder.DESC)
                .map {
                    ChapterTable.toDataClass(it)
                }
        }
    }

    suspend fun updateChapterListDatabase(
        mangaEntry: ResultRow,
        chapters: List<SChapter>,
        source: Source,
    ): List<SChapter> {
        val currentLatestChapterNumber = Manga.getLatestChapter(mangaEntry[MangaTable.id].value)?.chapterNumber ?: 0f
        val numberOfCurrentChapters = getCountOfMangaChapters(mangaEntry[MangaTable.id].value)
        // it's possible that the source returns a list containing chapters with the same url
        // once such duplicated chapters have been added, they aren't being removed anymore as long as there is
        // a chapter with the same url in the fetched chapter list, even if the duplicated chapter itself
        // does not exist anymore on the source
        val uniqueChapters = chapters.distinctBy { it.url }

        if (uniqueChapters.isEmpty()) {
            throw Exception("No chapters found")
        }

        // Recognize number for new chapters.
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
        // Komu: a stopped library update ends here, at a chapter boundary,
        // instead of reconciling the rest of a long list. The commit below
        // is never interrupted.
        val job = currentCoroutineContext().job
        uniqueChapters.forEach { chapter ->
            job.ensureActive()
            (source as? HttpSource)?.prepareNewChapter(chapter, sManga)
            val chapterNumber =
                ChapterRecognition.parseChapterNumber(
                    mangaEntry[MangaTable.title],
                    chapter.name,
                    chapter.chapter_number.toDouble(),
                )
            chapter.chapter_number = chapterNumber.toFloat()
            chapter.name = chapter.name.sanitize(mangaEntry[MangaTable.title])
            chapter.scanlator = chapter.scanlator?.ifBlank { null }?.trim()
        }

        val now = Instant.now()

        val chaptersInDb =
            transaction {
                ChapterTable
                    .selectAll()
                    .where { ChapterTable.manga eq mangaEntry[MangaTable.id].value }
                    .map { ChapterTable.toDataClass(it) }
                    .toList()
            }

        // new chapters after they have been added to the database for auto downloads
        val insertedChapterIds = mutableListOf<Int>()

        // Komu: indexed by url instead of a linear search per fetched chapter.
        val plan =
            planChapterList(
                uniqueChapters,
                chaptersInDb,
                mangaEntry[MangaTable.id].value,
                fetchedAtSeconds = now.epochSecond,
                nowMillis = now.toEpochMilli(),
                realUrlOf = { runCatching { (source as? HttpSource)?.getChapterUrl(it) }.getOrNull() },
                checkCancelled = { job.ensureActive() },
            )
        val chaptersToInsert = plan.toInsert

        val deletedChapterNumbers = TreeSet<Float>()
        val deletedReadChapterNumbers = TreeSet<Float>()
        val deletedBookmarkedChapterNumbers = TreeSet<Float>()
        val deletedDownloadedChapterByChapterNumber = mutableMapOf<Float, ChapterDataClass>()
        val deletedChapterNumberDateFetchMap = mutableMapOf<Float, Long>()

        // clear any orphaned/duplicate chapters that are in the db but not in `chapterList`
        val chapterUrls = uniqueChapters.map { it.url }.toSet()

        val chaptersIdsToDelete =
            chaptersInDb.mapNotNull { dbChapter ->
                if (!chapterUrls.contains(dbChapter.url)) {
                    if (dbChapter.read) deletedReadChapterNumbers.add(dbChapter.chapterNumber)
                    if (dbChapter.bookmarked) deletedBookmarkedChapterNumbers.add(dbChapter.chapterNumber)
                    if (dbChapter.downloaded) deletedDownloadedChapterByChapterNumber[dbChapter.chapterNumber] = dbChapter
                    deletedChapterNumbers.add(dbChapter.chapterNumber)
                    deletedChapterNumberDateFetchMap[dbChapter.chapterNumber] = dbChapter.fetchedAt
                    dbChapter.id
                } else {
                    null
                }
            }

        // Komu: a downloaded chapter's folder is named after the manga and its
        // source (extension code), so it is named here, from the source this
        // fetch used, before the protected section, whenever the commit may
        // touch a download: the section never resolves a source itself.
        val touchesDownloads = plan.toUpdate.any { it.stored.downloaded } || deletedDownloadedChapterByChapterNumber.isNotEmpty()
        val mangaDir = if (touchesDownloads) mangaDirName(mangaEntry[MangaTable.title], source.toString()) else null
        job.ensureActive()
        // Komu: the commit runs to its end once started. A stop that arrives
        // meanwhile takes effect after it, so a download folder renamed for
        // the new chapter name is never left behind by a rolled-back row.
        withContext(NonCancellable + withoutCallOwner()) {
            whileCommitting?.invoke()
            suspendTransaction {
                // we got some clean up due
                if (chaptersIdsToDelete.isNotEmpty()) {
                    DownloadManager.dequeue(chaptersIdsToDelete)
                    PageTable.deleteWhere { chapter inList chaptersIdsToDelete }
                    ChapterTable.deleteWhere { id inList chaptersIdsToDelete }
                }

                if (chaptersToInsert.isNotEmpty()) {
                    val insertedChapters =
                        ChapterTable
                            .batchInsert(chaptersToInsert) { chapter ->
                                this[ChapterTable.url] = chapter.url
                                this[ChapterTable.name] = chapter.name
                                this[ChapterTable.date_upload] = chapter.uploadDate
                                this[ChapterTable.chapter_number] = chapter.chapterNumber
                                this[ChapterTable.scanlator] = chapter.scanlator
                                this[ChapterTable.sourceOrder] = chapter.index
                                this[ChapterTable.fetchedAt] = chapter.fetchedAt
                                this[ChapterTable.manga] = chapter.mangaId
                                this[ChapterTable.realUrl] = chapter.realUrl
                                this[ChapterTable.memo] = chapter.memo
                                this[ChapterTable.isRead] = false
                                this[ChapterTable.isBookmarked] = false
                                this[ChapterTable.isDownloaded] = false
                                this[ChapterTable.lastModifiedAt] = chapter.lastModifiedAt
                                this[ChapterTable.version] = chapter.version
                                this[ChapterTable.pageCount] = -1

                                // is recognized chapter number
                                if (chapter.chapterNumber >= 0f && chapter.chapterNumber in deletedChapterNumbers) {
                                    this[ChapterTable.isRead] = chapter.chapterNumber in deletedReadChapterNumbers
                                    this[ChapterTable.isBookmarked] = chapter.chapterNumber in deletedBookmarkedChapterNumbers

                                    // Try to use the fetch date of the original entry to not pollute 'Updates' tab
                                    deletedChapterNumberDateFetchMap[chapter.chapterNumber]?.let {
                                        this[ChapterTable.fetchedAt] = it
                                    }
                                }
                            }.map { ChapterTable.toDataClass(it) }

                    insertedChapters.forEach { insertedChapterIds.add(it.id) }

                    val chaptersToPreserveDownload =
                        insertedChapters.filter { chapter ->
                            val deletedChapter =
                                deletedDownloadedChapterByChapterNumber[chapter.chapterNumber] ?: return@filter false

                            // For a new (unrecognized) chapter, we have to handle the existing downloads as obsolete in case the scanlator changed because we can't assume that the pages are still the same
                            val isSameScanlator = chapter.scanlator == deletedChapter.scanlator
                            val isPreservable = isSameScanlator && updateChapterDownloadDir(deletedChapter, chapter, mangaDir)

                            isPreservable
                        }

                    if (chaptersToPreserveDownload.isNotEmpty()) {
                        BatchUpdateStatement(ChapterTable)
                            .apply {
                                chaptersToPreserveDownload.forEach {
                                    addBatch(EntityID(it.id, ChapterTable))

                                    this[ChapterTable.isDownloaded] = true
                                    this[ChapterTable.pageCount] = deletedDownloadedChapterByChapterNumber[it.chapterNumber]!!.pageCount
                                }
                            }.toExecutable()
                            .execute(this@suspendTransaction)
                    }
                }

                // Komu: only rows whose columns change are written; an unchanged
                // chapter list costs no row update. The download folder check
                // (and rename) still runs for every downloaded chapter, as before.
                // Every match moves its download folder in order, as the batch
                // update did; a stored chapter matched twice (see
                // `ChapterListPlan.lastPerRow`) keeps the last match's values.
                val rowsToUpdate =
                    ChapterListPlan
                        .lastPerRow(
                            plan.toUpdate.map { (fetched, stored) ->
                                val downloadPreserved = !stored.downloaded || updateChapterDownloadDir(stored, fetched, mangaDir)
                                Triple(stored, ChapterListColumns.updated(fetched, stored, downloadPreserved), fetched.memo)
                            },
                        ) { it.first.id }
                        .mapNotNull { (stored, columns, memo) ->
                            if (columns == ChapterListColumns.stored(stored)) null else Triple(stored.id, columns, memo)
                        }
                if (rowsToUpdate.isNotEmpty()) {
                    BatchUpdateStatement(ChapterTable)
                        .apply {
                            rowsToUpdate.forEach { (id, columns, memo) ->
                                addBatch(EntityID(id, ChapterTable))

                                this[ChapterTable.name] = columns.name
                                this[ChapterTable.date_upload] = columns.uploadDate
                                this[ChapterTable.chapter_number] = columns.chapterNumber
                                this[ChapterTable.scanlator] = columns.scanlator
                                this[ChapterTable.sourceOrder] = columns.sourceOrder
                                this[ChapterTable.realUrl] = columns.realUrl
                                this[ChapterTable.memo] = memo
                                this[ChapterTable.isDownloaded] = columns.downloaded
                                this[ChapterTable.pageCount] = columns.pageCount
                            }
                        }.toExecutable()
                        .execute(this@suspendTransaction)
                }

                MangaTable.update({ MangaTable.id eq mangaEntry[MangaTable.id].value }) {
                    it[chaptersLastFetchedAt] = Instant.now().epochSecond
                }
            }

            if (mangaEntry[MangaTable.inLibrary]) {
                // We have to query the inserted chapters to get the up-to-date data. I.e. "last_modified_at" is not returned by the insert statement, due to being set by a DB trigger
                val insertedChapters =
                    transaction {
                        ChapterTable.selectAll().where { ChapterTable.id inList insertedChapterIds }.map(
                            ChapterTable::toDataClass,
                        )
                    }
                downloadNewChapters(
                    mangaEntry[MangaTable.id].value,
                    currentLatestChapterNumber,
                    numberOfCurrentChapters,
                    insertedChapters,
                )
            }
        }

        return uniqueChapters
    }

    private fun downloadNewChapters(
        mangaId: Int,
        prevLatestChapterNumber: Float,
        prevNumberOfChapters: Int,
        newChapters: List<ChapterDataClass>,
    ) {
        val log =
            KotlinLogging.logger(
                "${logger.name}::downloadNewChapters(" +
                    "mangaId= $mangaId, " +
                    "prevLatestChapterNumber= $prevLatestChapterNumber, " +
                    "prevNumberOfChapters= $prevNumberOfChapters, " +
                    "newChapters= ${newChapters.size}, " +
                    "autoDownloadNewChaptersLimit= ${serverConfig.autoDownloadNewChaptersLimit.value}, " +
                    "autoDownloadIgnoreReUploads= ${serverConfig.autoDownloadIgnoreReUploads.value}" +
                    ")",
            )

        if (!serverConfig.autoDownloadNewChapters.value) {
            log.debug { "automatic download is not configured" }
            return
        }

        if (newChapters.isEmpty()) {
            log.debug { "no new chapters available" }
            return
        }

        val wasInitialFetch = prevNumberOfChapters == 0
        if (wasInitialFetch) {
            log.debug { "skipping download on initial fetch" }
            return
        }

        if (!Manga.isInIncludedDownloadCategory(log, mangaId)) {
            return
        }

        val unreadChapters = Manga.getUnreadChapters(mangaId).subtract(newChapters.toSet())

        val skipDueToUnreadChapters = serverConfig.excludeEntryWithUnreadChapters.value && unreadChapters.isNotEmpty()
        if (skipDueToUnreadChapters) {
            log.debug { "ignore due to unread chapters" }
            return
        }

        val chapterIdsToDownload = getNewChapterIdsToDownload(newChapters, prevLatestChapterNumber)

        if (chapterIdsToDownload.isEmpty()) {
            log.debug { "no chapters available for download" }
            return
        }

        log.info { "download ${chapterIdsToDownload.size} new chapter(s)..." }

        DownloadManager.enqueue(EnqueueInput(chapterIdsToDownload))
    }

    private fun getNewChapterIdsToDownload(
        newChapters: List<ChapterDataClass>,
        prevLatestChapterNumber: Float,
    ): List<Int> {
        val reUploadedChapters = newChapters.filter { it.chapterNumber < prevLatestChapterNumber }
        val actualNewChapters = newChapters.subtract(reUploadedChapters.toSet()).toList()
        val chaptersToConsiderForDownloadLimit =
            if (serverConfig.autoDownloadIgnoreReUploads.value) {
                if (actualNewChapters.isNotEmpty()) actualNewChapters.removeDuplicates(actualNewChapters[0]) else emptyList()
            } else {
                newChapters.removeDuplicates(newChapters[0])
            }.sortedBy { it.index }

        val latestChapterToDownloadIndex =
            if (serverConfig.autoDownloadNewChaptersLimit.value == 0) {
                chaptersToConsiderForDownloadLimit.size
            } else {
                serverConfig.autoDownloadNewChaptersLimit.value.coerceIn(0, chaptersToConsiderForDownloadLimit.size)
            }
        val limitedChaptersToDownload = chaptersToConsiderForDownloadLimit.subList(0, latestChapterToDownloadIndex)
        val limitedChaptersToDownloadWithDuplicates =
            (
                limitedChaptersToDownload +
                    newChapters.filter { newChapter ->
                        limitedChaptersToDownload.find { it.chapterNumber == newChapter.chapterNumber } != null
                    }
            ).toSet()

        return limitedChaptersToDownloadWithDuplicates.map { it.id }
    }

    fun modifyChapter(
        mangaId: Int,
        chapterIndex: Int,
        isRead: Boolean?,
        isBookmarked: Boolean?,
        markPrevRead: Boolean?,
        lastPageRead: Int?,
    ): Int {
        val chapterId =
            transaction {
                val chapter =
                    ChapterTable
                        .selectAll()
                        .where { (ChapterTable.manga eq mangaId) and (ChapterTable.sourceOrder eq chapterIndex) }
                        .first()

                val chapterIdValue = chapter[ChapterTable.id].value

                if (listOf(isRead, isBookmarked, lastPageRead).any { it != null }) {
                    ChapterTable.update({ (ChapterTable.manga eq mangaId) and (ChapterTable.sourceOrder eq chapterIndex) }) { update ->
                        isRead?.also {
                            update[ChapterTable.isRead] = it
                        }
                        isBookmarked?.also {
                            update[ChapterTable.isBookmarked] = it
                        }
                        lastPageRead?.also {
                            update[ChapterTable.lastPageRead] = it
                            update[lastReadAt] = Instant.now().epochSecond
                        }
                    }
                }

                markPrevRead?.let {
                    ChapterTable.update({ (ChapterTable.manga eq mangaId) and (ChapterTable.sourceOrder less chapterIndex) }) {
                        it[ChapterTable.isRead] = markPrevRead
                    }
                }

                chapterIdValue
            }

        if (isRead == true || markPrevRead == true) {
            Track.asyncTrackChapter(setOf(mangaId))
        }

        return chapterId
    }

    @Serializable
    data class ChapterChange(
        val isRead: Boolean? = null,
        val isBookmarked: Boolean? = null,
        val lastPageRead: Int? = null,
        val delete: Boolean? = null,
    )

    @Serializable
    data class MangaChapterBatchEditInput(
        val chapterIds: List<Int>? = null,
        val chapterIndexes: List<Int>? = null,
        val change: ChapterChange?,
    )

    @Serializable
    data class ChapterBatchEditInput(
        val chapterIds: List<Int>? = null,
        val change: ChapterChange?,
    )

    suspend fun modifyChapters(
        input: MangaChapterBatchEditInput,
        mangaId: Int? = null,
    ) {
        // Make sure change is defined
        if (input.change == null) return
        val (isRead, isBookmarked, lastPageRead, delete) = input.change

        // Handle deleting separately
        if (delete == true) {
            deleteChapters(input, mangaId)
        }

        // return early if there are no other changes
        if (listOfNotNull(isRead, isBookmarked, lastPageRead).isEmpty()) return

        // Make sure some filter is defined
        val condition =
            when {
                mangaId != null -> {
                    // mangaId is not null, scope query under manga
                    when {
                        input.chapterIds != null -> {
                            (ChapterTable.manga eq mangaId) and (ChapterTable.id inList input.chapterIds)
                        }

                        input.chapterIndexes != null -> {
                            (ChapterTable.manga eq mangaId) and (ChapterTable.sourceOrder inList input.chapterIndexes)
                        }

                        else -> {
                            null
                        }
                    }
                }

                else -> {
                    // mangaId is null, only chapterIndexes is valid for this case
                    when {
                        input.chapterIds != null -> {
                            (ChapterTable.id inList input.chapterIds)
                        }

                        else -> {
                            null
                        }
                    }
                }
            } ?: return

        transaction {
            val now = Instant.now().epochSecond
            ChapterTable.update({ condition }) { update ->
                isRead?.also {
                    update[ChapterTable.isRead] = it
                }
                isBookmarked?.also {
                    update[ChapterTable.isBookmarked] = it
                }
                lastPageRead?.also {
                    update[ChapterTable.lastPageRead] = it
                    update[lastReadAt] = now
                }
            }
        }

        if (isRead == true) {
            val mangaIds =
                transaction {
                    ChapterTable
                        .selectAll()
                        .where(condition)
                        .map { it[ChapterTable.manga].value }
                        .toSet()
                }
            Track.asyncTrackChapter(mangaIds)
        }
    }

    fun getChaptersMetaMaps(chapterIds: List<Int>): Map<Int, Map<String, String>> =
        transaction {
            ChapterMetaTable
                .selectAll()
                .where { ChapterMetaTable.ref inList chapterIds }
                .groupBy { it[ChapterMetaTable.ref].value }
                .mapValues { it.value.associate { it[ChapterMetaTable.key] to it[ChapterMetaTable.value] } }
                .withDefault { emptyMap() }
        }

    fun getChapterMetaMap(chapter: Int): Map<String, String> =
        transaction {
            ChapterMetaTable
                .selectAll()
                .where { ChapterMetaTable.ref eq chapter }
                .associate { it[ChapterMetaTable.key] to it[ChapterMetaTable.value] }
        }

    fun modifyChapterMeta(
        mangaId: Int,
        chapterIndex: Int,
        key: String,
        value: String,
    ) {
        transaction {
            val chapterId =
                ChapterTable
                    .selectAll()
                    .where { (ChapterTable.manga eq mangaId) and (ChapterTable.sourceOrder eq chapterIndex) }
                    .first()[ChapterTable.id]
                    .value
            modifyChapterMeta(chapterId, key, value)
        }
    }

    fun modifyChapterMeta(
        chapterId: Int,
        key: String,
        value: String,
    ) {
        modifyChaptersMetas(mapOf(chapterId to mapOf(key to value)))
    }

    fun modifyChaptersMetas(metaByChapterId: Map<Int, Map<String, String>>) {
        transaction {
            val chapterIds = metaByChapterId.keys
            val metaKeys = metaByChapterId.flatMap { it.value.keys }

            val dbMetaByChapterId =
                ChapterMetaTable
                    .selectAll()
                    .where { (ChapterMetaTable.ref inList chapterIds) and (ChapterMetaTable.key inList metaKeys) }
                    .groupBy { it[ChapterMetaTable.ref].value }

            val existingMetaByMetaId =
                chapterIds.flatMap { chapterId ->
                    val dbMetaByKey = dbMetaByChapterId[chapterId].orEmpty().associateBy { it[ChapterMetaTable.key] }
                    val existingMetas = metaByChapterId[chapterId].orEmpty().filter { (key) -> key in dbMetaByKey.keys }

                    existingMetas.map { entry ->
                        val metaId = dbMetaByKey[entry.key]!![ChapterMetaTable.id].value

                        metaId to entry
                    }
                }

            val newMetaByChapterId =
                chapterIds.flatMap { chapterId ->
                    val dbMetaByKey = dbMetaByChapterId[chapterId].orEmpty().associateBy { it[ChapterMetaTable.key] }

                    metaByChapterId[chapterId]
                        .orEmpty()
                        .filter { entry -> entry.key !in dbMetaByKey.keys }
                        .map { entry -> chapterId to entry }
                }

            if (existingMetaByMetaId.isNotEmpty()) {
                BatchUpdateStatement(ChapterMetaTable)
                    .apply {
                        existingMetaByMetaId.forEach { (metaId, entry) ->
                            addBatch(EntityID(metaId, ChapterMetaTable))
                            this[ChapterMetaTable.value] = entry.value
                        }
                    }.toExecutable()
                    .execute(this@transaction)
            }

            if (newMetaByChapterId.isNotEmpty()) {
                ChapterMetaTable.batchInsert(newMetaByChapterId) { (chapterId, entry) ->
                    this[ChapterMetaTable.ref] = EntityID(chapterId, ChapterTable)
                    this[ChapterMetaTable.key] = entry.key
                    this[ChapterMetaTable.value] = entry.value
                }
            }
        }
    }

    suspend fun deleteChapter(
        mangaId: Int,
        chapterIndex: Int,
    ) {
        suspendTransaction {
            val chapterId =
                ChapterTable
                    .selectAll()
                    .where { (ChapterTable.manga eq mangaId) and (ChapterTable.sourceOrder eq chapterIndex) }
                    .first()[ChapterTable.id]
                    .value

            ChapterDownloadHelper.delete(mangaId, chapterId)

            ChapterTable.update({ (ChapterTable.manga eq mangaId) and (ChapterTable.sourceOrder eq chapterIndex) }) {
                it[isDownloaded] = false
            }
        }
    }

    private suspend fun deleteChapters(
        input: MangaChapterBatchEditInput,
        mangaId: Int? = null,
    ) {
        if (input.chapterIds != null) {
            deleteChapters(input.chapterIds)
        } else if (input.chapterIndexes != null && mangaId != null) {
            suspendTransaction {
                val chapterIds =
                    ChapterTable
                        .select(ChapterTable.manga, ChapterTable.id)
                        .where {
                            (ChapterTable.sourceOrder inList input.chapterIndexes) and
                                (ChapterTable.manga eq mangaId)
                        }.map { row ->
                            val chapterId = row[ChapterTable.id].value
                            ChapterDownloadHelper.delete(mangaId, chapterId)

                            chapterId
                        }

                ChapterTable.update({ ChapterTable.id inList chapterIds }) {
                    it[isDownloaded] = false
                }
            }
        }
    }

    suspend fun deleteChapters(chapterIds: List<Int>) {
        suspendTransaction {
            ChapterTable
                .select(ChapterTable.manga, ChapterTable.id)
                .where { ChapterTable.id inList chapterIds }
                .forEach { row ->
                    val chapterMangaId = row[ChapterTable.manga].value
                    val chapterId = row[ChapterTable.id].value
                    ChapterDownloadHelper.delete(chapterMangaId, chapterId)
                }

            ChapterTable.update({ ChapterTable.id inList chapterIds }) {
                it[isDownloaded] = false
            }
        }
    }

    fun getRecentChapters(
        pageNum: Int,
        beforeFetchedAt: Long? = null,
        beforeId: Int? = null,
    ): RecentChaptersPage {
        require(pageNum >= 0) { "Page number must be nonnegative" }
        require((beforeFetchedAt == null) == (beforeId == null)) { "Both recent chapter cursor fields are required" }
        require(beforeFetchedAt == null || beforeFetchedAt >= 0) { "Cursor timestamp must be nonnegative" }
        require(beforeId == null || beforeId > 0) { "Cursor chapter ID must be positive" }
        return transaction {
            // Keep the ordered scan on ChapterTable: an inner join lets H2 start
            // from MangaTable and sort every qualifying chapter before the LIMIT.
            val eligibleIds =
                ChapterTable
                    .select(ChapterTable.id)
                    .where {
                        exists(
                            MangaTable.select(MangaTable.id).where {
                                (MangaTable.id eq ChapterTable.manga) and
                                    (MangaTable.inLibrary eq true) and
                                    (ChapterTable.fetchedAt greater MangaTable.inLibraryAt)
                            },
                        )
                    }.orderBy(ChapterTable.fetchedAt to SortOrder.DESC, ChapterTable.id to SortOrder.DESC)
                    .limit(PAGINATION_FACTOR + 1)
            val recentIds: AbstractQuery<*> =
                if (beforeFetchedAt != null && beforeId != null) {
                    // H2's tuple/OR comparison only seeks on fetched_at, then scans
                    // a whole equal-timestamp group. Two disjoint bounded scans let
                    // the index seek on BOTH columns without OFFSET or raw SQL.
                    val sameTime =
                        eligibleIds
                            .copy()
                            .andWhere { (ChapterTable.fetchedAt eq beforeFetchedAt) and (ChapterTable.id less beforeId) }
                            .alias("recent_same_time")
                    val older =
                        eligibleIds
                            .copy()
                            .andWhere { ChapterTable.fetchedAt lessEq beforeFetchedAt - 1 }
                            .alias("recent_older")
                    // Derived tables retain each branch's ORDER/LIMIT on H2 as well
                    // as PostgreSQL; Exposed does not allow limited union operands.
                    UnionAll(sameTime.select(sameTime[ChapterTable.id]), older.select(older[ChapterTable.id]))
                } else {
                    eligibleIds.offset(pageNum.toLong() * PAGINATION_FACTOR)
                }
            // Each candidate branch returns at most 51 IDs; hydrate only the first
            // 51 joined rows in the SAME statement/snapshot. Separate
            // queries could lose a manga deleted between ID selection and hydration.
            val rows =
                (ChapterTable innerJoin MangaTable)
                    .selectAll()
                    .where { ChapterTable.id inSubQuery recentIds }
                    .orderBy(ChapterTable.fetchedAt to SortOrder.DESC, ChapterTable.id to SortOrder.DESC)
                    .limit(PAGINATION_FACTOR + 1)
                    .toList()
            RecentChaptersPage(
                rows.take(PAGINATION_FACTOR).map {
                    MangaChapterDataClass(MangaTable.toDataClass(it), ChapterTable.toDataClass(it))
                },
                rows.size > PAGINATION_FACTOR,
            )
        }
    }

    fun updateChapterProgress(
        mangaId: Int,
        chapterIndex: Int,
        pageNo: Int,
    ): Int {
        val chapterData =
            transaction {
                ChapterTable
                    .selectAll()
                    .where {
                        (ChapterTable.sourceOrder eq chapterIndex) and
                            (ChapterTable.manga eq mangaId)
                    }.first()
                    .let { ChapterTable.toDataClass(it) }
            }

        val oneIndexedPageNo = pageNo.inc()
        val isRead = chapterData.pageCount.takeIf { it == oneIndexedPageNo }?.let { true }

        modifyChapter(
            mangaId,
            chapterIndex,
            isRead = isRead,
            lastPageRead = pageNo,
            isBookmarked = null,
            markPrevRead = null,
        )

        return chapterData.id
    }
}
