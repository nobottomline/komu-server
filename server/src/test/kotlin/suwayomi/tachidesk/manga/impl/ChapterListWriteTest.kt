package suwayomi.tachidesk.manga.impl

import eu.kanade.tachiyomi.source.model.SChapter
import eu.kanade.tachiyomi.source.model.SManga
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.h2.tools.TriggerAdapter
import org.jetbrains.exposed.v1.core.SortOrder
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.update.StallingSource
import suwayomi.tachidesk.manga.impl.update.UpdateOnlySource
import suwayomi.tachidesk.manga.impl.util.afterDownloadFolderMoved
import suwayomi.tachidesk.manga.impl.util.getChapterDownloadPath
import suwayomi.tachidesk.manga.impl.util.getMangaDownloadDir
import suwayomi.tachidesk.manga.impl.util.source.GetSource
import suwayomi.tachidesk.manga.model.table.ChapterTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.toDataClass
import suwayomi.tachidesk.test.ApplicationTest
import suwayomi.tachidesk.test.clearTables
import suwayomi.tachidesk.test.createLibraryManga
import java.io.File
import java.sql.Connection
import java.sql.ResultSet
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Counts the chapter rows an UPDATE statement writes. */
class ChapterRowUpdateCounter : TriggerAdapter() {
    override fun fire(
        conn: Connection,
        oldRow: ResultSet?,
        newRow: ResultSet?,
    ) {
        rows.incrementAndGet()
    }

    companion object {
        val rows = AtomicInteger()
    }
}

/**
 * Komu: a chapter list fetch writes only the stored chapters it changes, and
 * still records the fetch on the title (`chaptersLastFetchedAt`).
 */
class ChapterListWriteTest : ApplicationTest() {
    private val source =
        object : UpdateOnlySource() {
            override val id = 0x5107_0002L
            override val name = "Chapter list write source"

            override suspend fun getMangaUpdate(
                manga: eu.kanade.tachiyomi.source.model.SManga,
                chapters: List<SChapter>,
                fetchDetails: Boolean,
                fetchChapters: Boolean,
            ) = throw UnsupportedOperationException()
        }

    @BeforeEach
    fun installCounter() {
        transaction {
            exec(
                "CREATE TRIGGER IF NOT EXISTS komu_test_chapter_row_updates AFTER UPDATE ON chapter FOR EACH ROW " +
                    "CALL \"${ChapterRowUpdateCounter::class.java.name}\"",
            )
        }
    }

    @AfterEach
    fun cleanup() {
        afterDownloadFolderMoved = null
        GetSource.unregisterSource(source.id)
        transaction { exec("DROP TRIGGER IF EXISTS komu_test_chapter_row_updates") }
        clearTables(ChapterTable, MangaTable)
    }

    /** The source's list, newest first: chapter `n` has url `/c/n`. */
    private fun sourceList(
        count: Int,
        rename: Map<Int, String> = emptyMap(),
        scanlator: String? = null,
    ): List<SChapter> =
        (count downTo 1).map { n ->
            SChapter.create().apply {
                url = "/c/$n"
                name = rename[n] ?: "Chapter $n"
                chapter_number = n.toFloat()
                date_upload = 1_700_000_000_000 + n
                this.scanlator = scanlator
            }
        }

    private fun fetch(
        mangaId: Int,
        chapters: List<SChapter>,
    ): Int {
        val entry = transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first() }
        ChapterRowUpdateCounter.rows.set(0)
        runBlocking { Chapter.updateChapterListDatabase(entry, chapters, source) }
        return ChapterRowUpdateCounter.rows.get()
    }

    private fun lastFetched(mangaId: Int) =
        transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.first()[MangaTable.chaptersLastFetchedAt] }

    private fun stored(mangaId: Int) =
        transaction {
            ChapterTable
                .selectAll()
                .where { ChapterTable.manga eq mangaId }
                .orderBy(ChapterTable.sourceOrder to SortOrder.ASC)
                .map { ChapterTable.toDataClass(it) }
        }

    @Test
    fun `an unchanged list writes no chapter row and still records the fetch`() {
        val manga = createLibraryManga("Unchanged list title")
        fetch(manga, sourceList(1_000))
        val before = stored(manga)
        transaction { MangaTable.update({ MangaTable.id eq manga }) { it[chaptersLastFetchedAt] = 0 } }

        val written = fetch(manga, sourceList(1_000))

        assertEquals(0, written, "no chapter row is rewritten")
        assertEquals(before, stored(manga))
        assertTrue(lastFetched(manga) > 0, "the fetch is recorded on the title")
    }

    @Test
    fun `a new chapter and a renamed chapter write only the rows that change`() {
        val manga = createLibraryManga("Changed list title")
        fetch(manga, sourceList(1_000))
        val before = stored(manga).associateBy { it.url }

        // Chapter 1001 is new; chapter 500 is renamed. Every source order
        // stays (the new chapter is the newest), so only chapter 500 changes.
        val written = fetch(manga, sourceList(1_001, rename = mapOf(500 to "Chapter 500 (fixed)")))

        assertEquals(1, written)
        val after = stored(manga).associateBy { it.url }
        assertEquals(1_001, after.size)
        assertEquals("Chapter 500 (fixed)", after.getValue("/c/500").name)
        assertEquals(before.getValue("/c/500").id, after.getValue("/c/500").id)
        assertEquals(before - "/c/500", after - "/c/500" - "/c/1001", "every other row is as it was")
    }

    @Test
    fun `values longer than their columns are compared as stored`() {
        val manga = createLibraryManga("Long values title")
        val longName = "Chapter " + "n".repeat(600)
        val longScanlator = "Group " + "s".repeat(300)
        val list = { sourceList(3, rename = mapOf(2 to longName), scanlator = longScanlator) }
        fetch(manga, list())

        assertEquals(0, fetch(manga, list()), "a truncated value that did not change is not rewritten")
        assertEquals(512, stored(manga).first { it.url == "/c/2" }.name.length)
    }

    @Test
    fun `a chapter numbered -0 is not rewritten on every fetch`() {
        val manga = createLibraryManga("Negative zero title")
        val list = { sourceList(3).onEach { if (it.url == "/c/1") it.chapter_number = -0f } }
        fetch(manga, list())

        assertEquals(0, fetch(manga, list()))
    }

    @Test
    fun `a commit cancelled half-way still renames the chapter and its download together`() {
        val manga = createLibraryManga("Cancelled commit title")
        val sourceId = source.id
        GetSource.registerSource(sourceId to source)
        transaction { MangaTable.update({ MangaTable.id eq manga }) { it[MangaTable.sourceReference] = sourceId } }
        fetch(manga, sourceList(3))
        val stored = stored(manga).first { it.url == "/c/2" }
        transaction {
            ChapterTable.update({ ChapterTable.id eq stored.id }) {
                it[ChapterTable.isDownloaded] = true
                it[ChapterTable.pageCount] = 5
            }
        }
        val oldFolder = File(runBlocking { getChapterDownloadPath(manga, stored.name, stored.scanlator) })
        File(runBlocking { getChapterDownloadPath(manga, "Chapter 2 (fixed)", stored.scanlator) }).deleteRecursively()
        oldFolder.mkdirs()
        File(oldFolder, "001.jpg").writeText("page")

        // The stop arrives right after the download folder moved.
        val entry = transaction { MangaTable.selectAll().where { MangaTable.id eq manga }.first() }
        val renamed = sourceList(3, rename = mapOf(2 to "Chapter 2 (fixed)"))
        runBlocking {
            val job =
                launch {
                    val update = coroutineContext.job
                    afterDownloadFolderMoved = { update.cancel() }
                    Chapter.updateChapterListDatabase(entry, renamed, source)
                }
            job.join()
        }

        val after = stored(manga).first { it.url == "/c/2" }
        assertEquals("Chapter 2 (fixed)", after.name, "the commit ran to its end")
        assertTrue(after.downloaded)
        val newFolder = File(runBlocking { getChapterDownloadPath(manga, after.name, after.scanlator) })
        assertTrue(File(newFolder, "001.jpg").exists(), "the download moved with the row")
        assertTrue(!oldFolder.exists())
        newFolder.deleteRecursively()
    }

    @Test
    fun `a manga write cancelled half-way still renames the title and its download folder together`() {
        val manga = createLibraryManga("Old manga title")
        val sourceId = source.id
        GetSource.registerSource(sourceId to source)
        transaction { MangaTable.update({ MangaTable.id eq manga }) { it[MangaTable.sourceReference] = sourceId } }
        val oldFolder = File(getMangaDownloadDir("Old manga title", source.toString()))
        File(getMangaDownloadDir("New manga title", source.toString())).deleteRecursively()
        oldFolder.mkdirs()
        File(oldFolder, "marker").writeText("downloads")

        val entry = transaction { MangaTable.selectAll().where { MangaTable.id eq manga }.first() }
        val fetched = SManga.create().apply { title = "New manga title" }
        runBlocking {
            launch {
                val update = coroutineContext.job
                afterDownloadFolderMoved = { update.cancel() }
                Manga.updateMangaDatabase(entry, source, fetched)
            }.join()
        }

        val title = transaction { MangaTable.selectAll().where { MangaTable.id eq manga }.first()[MangaTable.title] }
        assertEquals("New manga title", title, "the write ran to its end")
        val newFolder = File(getMangaDownloadDir("New manga title", source.toString()))
        assertTrue(File(newFolder, "marker").exists(), "the downloads moved with the title")
        assertTrue(!oldFolder.exists())
        newFolder.deleteRecursively()
    }

    @Test
    fun `a chapter matched twice moves its download in the source's order, as before`() {
        // Stored A and B, both downloaded. The source lists A (as A), B (renamed C) and a second url
        // that its prepareNewChapter turns into A's, named B: A stays, B moves to C, then A moves to B.
        val normalizing =
            object : StallingSource("https://example.invalid", "/unused", name = "Normalizing source") {
                override fun prepareNewChapter(
                    chapter: SChapter,
                    manga: SManga,
                ) {
                    if (chapter.url == "/c/a-alt") chapter.url = "/c/a"
                }
            }
        val manga = createLibraryManga("Normalized title")
        val sourceId = normalizing.id
        GetSource.registerSource(sourceId to normalizing)
        try {
            transaction { MangaTable.update({ MangaTable.id eq manga }) { it[MangaTable.sourceReference] = sourceId } }
            val chapter = { url: String, name: String ->
                SChapter.create().apply {
                    this.url = url
                    this.name = name
                    chapter_number = -1f
                }
            }
            val entry = { transaction { MangaTable.selectAll().where { MangaTable.id eq manga }.first() } }
            val folderOf = { name: String -> File(runBlocking { getChapterDownloadPath(manga, name, null) }) }
            // The test root outlives runs: start without folders of an earlier one.
            listOf("A", "B", "C").forEach { folderOf(it).deleteRecursively() }
            runBlocking { Chapter.updateChapterListDatabase(entry(), listOf(chapter("/c/b", "B"), chapter("/c/a", "A")), normalizing) }
            stored(manga).forEach { stored ->
                transaction { ChapterTable.update({ ChapterTable.id eq stored.id }) { it[ChapterTable.isDownloaded] = true } }
                val folder = File(runBlocking { getChapterDownloadPath(manga, stored.name, stored.scanlator) })
                folder.mkdirs()
                File(folder, "page").writeText(stored.url)
            }

            // Newest first: reversed, the matches are A->A, B->C, A->B.
            val fetched = listOf(chapter("/c/a-alt", "B"), chapter("/c/b", "C"), chapter("/c/a", "A"))
            runBlocking { Chapter.updateChapterListDatabase(entry(), fetched, normalizing) }

            val after = stored(manga).associateBy { it.url }
            assertEquals("B", after.getValue("/c/a").name, "A is written with its last match")
            assertEquals("C", after.getValue("/c/b").name)
            assertTrue(after.values.all { it.downloaded }, "both downloads were preserved: $after")
            assertEquals("/c/a", File(folderOf("B"), "page").readText())
            assertEquals("/c/b", File(folderOf("C"), "page").readText())
            listOf("A", "B", "C").forEach { folderOf(it).deleteRecursively() }
        } finally {
            GetSource.unregisterSource(sourceId)
        }
    }

    @Test
    fun `a chapter matched twice ends with its download where its row says`() {
        // Stored A, downloaded. The source lists A renamed X, then a second url that its
        // prepareNewChapter turns into A's, named B: the row says B, so the folder must be B.
        val normalizing =
            object : StallingSource("https://example.invalid", "/unused", name = "Normalizing source two") {
                override fun prepareNewChapter(
                    chapter: SChapter,
                    manga: SManga,
                ) {
                    if (chapter.url == "/c/a-alt") chapter.url = "/c/a"
                }
            }
        val manga = createLibraryManga("Twice matched title")
        val sourceId = normalizing.id
        GetSource.registerSource(sourceId to normalizing)
        try {
            transaction { MangaTable.update({ MangaTable.id eq manga }) { it[MangaTable.sourceReference] = sourceId } }
            val chapter = { url: String, name: String ->
                SChapter.create().apply {
                    this.url = url
                    this.name = name
                    chapter_number = -1f
                }
            }
            val entry = { transaction { MangaTable.selectAll().where { MangaTable.id eq manga }.first() } }
            runBlocking { Chapter.updateChapterListDatabase(entry(), listOf(chapter("/c/a", "A")), normalizing) }
            val storedA = stored(manga).single()
            transaction { ChapterTable.update({ ChapterTable.id eq storedA.id }) { it[ChapterTable.isDownloaded] = true } }
            val folderOf = { name: String -> File(runBlocking { getChapterDownloadPath(manga, name, null) }) }
            listOf("A", "B", "X").forEach { folderOf(it).deleteRecursively() }
            folderOf("A").mkdirs()
            File(folderOf("A"), "page").writeText("a")

            runBlocking { Chapter.updateChapterListDatabase(entry(), listOf(chapter("/c/a-alt", "B"), chapter("/c/a", "X")), normalizing) }

            val after = stored(manga).single()
            assertEquals("B", after.name)
            assertTrue(after.downloaded)
            assertEquals("a", File(folderOf("B"), "page").readText(), "the folder is where the row says")
            assertTrue(!folderOf("X").exists())
            listOf("A", "B", "X").forEach { folderOf(it).deleteRecursively() }
        } finally {
            GetSource.unregisterSource(sourceId)
        }
    }

    @Test
    fun `renumbering rewrites the rows whose source order moves`() {
        val manga = createLibraryManga("Renumbered list title")
        fetch(manga, sourceList(10))

        // The source drops chapter 1: every remaining chapter's order moves down by one.
        val written = fetch(manga, sourceList(10).dropLast(1))

        assertEquals(9, written)
        assertEquals((1..9).toList(), stored(manga).map { it.index })
        assertEquals((2..10).map { "/c/$it" }, stored(manga).map { it.url })
    }
}
