package suwayomi.tachidesk.graphql.dataLoaders

import eu.kanade.tachiyomi.source.local.LocalSource
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.insertAndGetId
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.graphql.server.toGraphQLContext
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.test.ApplicationTest
import java.util.UUID

class HasDuplicateChaptersForMangaDataLoaderTest : ApplicationTest() {
    @Test
    fun `duplicates - finds the manga with two chapters of the same number`() {
        val created = mutableListOf<Int>()
        try {
            val duplicated = createLibraryManga("Duplicated").also(created::add)
            insertChapter(duplicated, "Chapter 1", 1, chapterNumber = 1f)
            insertChapter(duplicated, "Chapter 2", 2, chapterNumber = 2f)
            insertChapter(duplicated, "Chapter 2 (other scanlator)", 3, chapterNumber = 2f)

            val unique = createLibraryManga("Unique").also(created::add)
            insertChapter(unique, "Chapter 1", 1, chapterNumber = 1f)
            insertChapter(unique, "Chapter 1.5", 2, chapterNumber = 1.5f)

            val unnumbered = createLibraryManga("Unnumbered").also(created::add)
            insertChapter(unnumbered, "Extra", 1, chapterNumber = -1f)
            insertChapter(unnumbered, "Extra 2", 2, chapterNumber = -1f)

            val empty = createLibraryManga("Empty").also(created::add)

            val result = loadHasDuplicateChapters(listOf(duplicated, unique, unnumbered, empty))
            assertEquals(listOf(true, false, false, false), result)
        } finally {
            cleanupManga(created)
        }
    }

    @Test
    fun `duplicates - only looks at the requested manga`() {
        val created = mutableListOf<Int>()
        try {
            val requested = createLibraryManga("Requested").also(created::add)
            insertChapter(requested, "Chapter 1", 1, chapterNumber = 1f)

            val other = createLibraryManga("Other").also(created::add)
            insertChapter(other, "Chapter 1", 1, chapterNumber = 1f)
            insertChapter(other, "Chapter 1 again", 2, chapterNumber = 1f)

            assertEquals(listOf(false), loadHasDuplicateChapters(listOf(requested)))
        } finally {
            cleanupManga(created)
        }
    }

    private fun loadHasDuplicateChapters(mangaIds: List<Int>): List<Boolean> {
        val dataLoader = HasDuplicateChaptersForMangaDataLoader().getDataLoader(emptyMap<Any, Any>().toGraphQLContext())
        val values = dataLoader.loadMany(mangaIds)
        dataLoader.dispatch()
        return values.join()
    }

    private fun createLibraryManga(title: String): Int =
        transaction {
            MangaTable
                .insertAndGetId {
                    it[MangaTable.url] = "dup-test/${UUID.randomUUID()}"
                    it[MangaTable.title] = title
                    it[MangaTable.sourceReference] = LocalSource.ID
                    it[MangaTable.inLibrary] = true
                }.value
        }

    private fun insertChapter(
        mangaId: Int,
        name: String,
        sourceOrder: Int,
        chapterNumber: Float,
    ) {
        transaction {
            ChapterTable.insert {
                it[ChapterTable.url] = "dup-ch/${UUID.randomUUID()}"
                it[ChapterTable.name] = name
                it[ChapterTable.chapter_number] = chapterNumber
                it[ChapterTable.sourceOrder] = sourceOrder
                it[ChapterTable.manga] = mangaId
            }
        }
    }

    private fun cleanupManga(ids: List<Int>) {
        if (ids.isEmpty()) return
        transaction {
            ids.forEach { id ->
                ChapterTable.deleteWhere { ChapterTable.manga eq id }
                MangaTable.deleteWhere { MangaTable.id eq id }
            }
        }
    }
}
