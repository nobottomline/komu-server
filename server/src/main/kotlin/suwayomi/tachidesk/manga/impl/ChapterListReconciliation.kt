package suwayomi.tachidesk.manga.impl

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import eu.kanade.tachiyomi.source.model.SChapter
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import org.jetbrains.exposed.v1.core.Column
import suwayomi.tachidesk.graphql.types.DatabaseType
import suwayomi.tachidesk.manga.model.dataclass.ChapterDataClass
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.columns.TruncatingVarCharColumn
import suwayomi.tachidesk.server.serverConfig
import kotlin.math.max

/**
 * Komu: how a fetched chapter list maps onto the stored one.
 *
 * - [toInsert]: fetched chapters with no stored chapter of the same url, in
 *   the order they are inserted (oldest first, the source order reversed).
 * - [toUpdate]: each fetched chapter with the stored chapter it updates.
 */
internal class ChapterListPlan(
    val toInsert: List<ChapterDataClass>,
    val toUpdate: List<MatchedChapter>,
) {
    companion object {
        /**
         * One entry per row: the last for each [id], at its own position. A
         * source's `prepareNewChapter` can turn two fetched urls into one
         * stored url, and the batch update applied every match in turn, so
         * the last won.
         */
        fun <T> lastPerRow(
            entries: List<T>,
            id: (T) -> Int,
        ): List<T> = entries.asReversed().distinctBy(id).asReversed()
    }
}

internal data class MatchedChapter(
    val fetched: ChapterDataClass,
    val stored: ChapterDataClass,
)

/**
 * Komu: matches the fetched chapters ([uniqueChapters], distinct by url, in
 * source order, newest first) with the stored ones ([chaptersInDb]) in one
 * pass over each list.
 *
 * A fetched chapter updates the first stored chapter of its url in
 * [chaptersInDb]'s order, the rule of the linear search this replaces (the
 * stored list can hold duplicate urls from older fetches). [checkCancelled]
 * runs once per stored and once per fetched chapter.
 */
internal fun planChapterList(
    uniqueChapters: List<SChapter>,
    chaptersInDb: List<ChapterDataClass>,
    mangaId: Int,
    fetchedAtSeconds: Long,
    nowMillis: Long,
    realUrlOf: (SChapter) -> String?,
    checkCancelled: () -> Unit = {},
): ChapterListPlan {
    val storedByUrl = HashMap<String, ChapterDataClass>(chaptersInDb.size * 2)
    chaptersInDb.forEach {
        checkCancelled()
        storedByUrl.putIfAbsent(it.url, it)
    }

    // Used to not set upload date of older chapters
    // to a higher value than newer chapters
    var maxSeenUploadDate = 0L
    val toInsert = mutableListOf<ChapterDataClass>() // do not yet have an ID from the database
    val toUpdate = mutableListOf<MatchedChapter>()

    uniqueChapters.reversed().forEachIndexed { index, fetchedChapter ->
        checkCancelled()
        val chapterEntry = storedByUrl[fetchedChapter.url]

        val chapterData =
            ChapterDataClass.fromSChapter(
                fetchedChapter,
                chapterEntry?.id ?: 0,
                index + 1,
                fetchedAtSeconds,
                mangaId,
                realUrlOf(fetchedChapter),
            )

        if (chapterEntry == null) {
            val newChapterData =
                if (chapterData.uploadDate == 0L) {
                    val altDateUpload = if (maxSeenUploadDate == 0L) nowMillis else maxSeenUploadDate
                    chapterData.copy(uploadDate = altDateUpload)
                } else {
                    maxSeenUploadDate = max(maxSeenUploadDate, chapterData.uploadDate)
                    chapterData
                }
            toInsert.add(newChapterData)
        } else {
            val newChapterData =
                if (chapterData.uploadDate == 0L) {
                    chapterData.copy(uploadDate = chapterEntry.uploadDate)
                } else {
                    chapterData
                }
            toUpdate.add(MatchedChapter(newChapterData, chapterEntry))
        }
    }
    return ChapterListPlan(toInsert, toUpdate)
}

/**
 * Komu: the columns a chapter list update writes to a stored chapter, as the
 * database stores them (a name or scanlator longer than its column is
 * truncated; `memo` as its JSON text, key order included; on H2, a chapter
 * number of -0.0 as the 0.0 it keeps, while PostgreSQL keeps the sign).
 * Equal values mean the update would rewrite the row unchanged, so it is
 * skipped.
 */
internal data class ChapterListColumns(
    val name: String,
    val uploadDate: Long,
    val chapterNumber: Float,
    val scanlator: String?,
    val sourceOrder: Int,
    val realUrl: String?,
    val memo: String,
    val downloaded: Boolean,
    val pageCount: Int,
) {
    companion object {
        /** H2 keeps -0.0 as 0.0; PostgreSQL keeps it. */
        private fun storedFloat(value: Float): Float = if (value == 0f && serverConfig.databaseType.value == DatabaseType.H2) 0f else value

        /** The JSON text the memo column stores. */
        private fun memoText(memo: JsonObject): String = if (memo.isEmpty()) "{}" else Json.encodeToString(memo)

        private fun stored(
            column: Column<*>,
            value: String,
        ): String = (column.columnType as TruncatingVarCharColumn).storedValue(value)

        /** What [chapter] holds now. */
        fun stored(chapter: ChapterDataClass) =
            ChapterListColumns(
                name = chapter.name,
                uploadDate = chapter.uploadDate,
                chapterNumber = storedFloat(chapter.chapterNumber),
                scanlator = chapter.scanlator,
                sourceOrder = chapter.index,
                realUrl = chapter.realUrl,
                memo = memoText(chapter.memo),
                downloaded = chapter.downloaded,
                pageCount = chapter.pageCount,
            )

        /** What the update writes: [fetched]'s values, [stored]'s download state unless it was lost. */
        fun updated(
            fetched: ChapterDataClass,
            stored: ChapterDataClass,
            downloadPreserved: Boolean,
        ) = ChapterListColumns(
            name = stored(ChapterTable.name, fetched.name),
            uploadDate = fetched.uploadDate,
            chapterNumber = storedFloat(fetched.chapterNumber),
            scanlator = fetched.scanlator?.let { stored(ChapterTable.scanlator, it) },
            sourceOrder = fetched.index,
            realUrl = fetched.realUrl,
            memo = memoText(fetched.memo),
            downloaded = stored.downloaded && downloadPreserved,
            pageCount = if (stored.downloaded && !downloadPreserved) -1 else stored.pageCount,
        )
    }
}
