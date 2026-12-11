@file:Suppress("ktlint:standard:property-naming")

package suwayomi.tachidesk.manga.impl

import eu.kanade.tachiyomi.source.model.SChapter
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.util.lang.EMPTY
import suwayomi.tachidesk.manga.model.dataclass.ChapterDataClass
import suwayomi.tachidesk.test.ApplicationTest
import kotlin.math.max
import kotlin.random.Random
import kotlin.test.assertEquals
import kotlin.test.assertSame
import kotlin.test.assertTrue

/**
 * Komu: [planChapterList] makes exactly the decisions of the linear search it
 * replaced, on large lists with duplicate urls, renumbering, removals and
 * missing upload dates, at a cost linear in the list sizes.
 */
// ApplicationTest: comparing columns reads ChapterTable, which needs the server config.
class ChapterListReconciliationTest : ApplicationTest() {
    /** An SChapter that counts the reads of its url: the matching's unit of work. */
    private class CountingChapter(
        private val urlValue: String,
        private val reads: IntArray,
    ) : SChapter {
        override var url: String
            get() = urlValue.also { reads[0]++ }
            set(_) = throw UnsupportedOperationException()
        override lateinit var name: String
        override var date_upload: Long = 0
        override var chapter_number: Float = -1f
        override var scanlator: String? = null
        override var memo: JsonObject = JsonObject.EMPTY
    }

    private data class Plan(
        val toInsert: List<ChapterDataClass>,
        val toUpdate: List<Pair<ChapterDataClass, ChapterDataClass>>,
    )

    /** The matching as it was before Komu indexed it (Chapter.kt at komu-v2.4.2477), verbatim in substance. */
    private fun linearPlan(
        uniqueChapters: List<SChapter>,
        chaptersInDb: List<ChapterDataClass>,
        mangaId: Int,
        fetchedAt: Long,
        nowMillis: Long,
    ): Plan {
        var maxSeenUploadDate = 0L
        val chaptersToInsert = mutableListOf<ChapterDataClass>()
        val chaptersToUpdate = mutableListOf<Pair<ChapterDataClass, ChapterDataClass>>()
        uniqueChapters.reversed().forEachIndexed { index, fetchedChapter ->
            val chapterEntry = chaptersInDb.find { it.url == fetchedChapter.url }
            val chapterData =
                ChapterDataClass.fromSChapter(fetchedChapter, chapterEntry?.id ?: 0, index + 1, fetchedAt, mangaId, realUrl(fetchedChapter))
            if (chapterEntry == null) {
                val newChapterData =
                    if (chapterData.uploadDate == 0L) {
                        val altDateUpload = if (maxSeenUploadDate == 0L) nowMillis else maxSeenUploadDate
                        chapterData.copy(uploadDate = altDateUpload)
                    } else {
                        maxSeenUploadDate = max(maxSeenUploadDate, chapterData.uploadDate)
                        chapterData
                    }
                chaptersToInsert.add(newChapterData)
            } else {
                val newChapterData =
                    if (chapterData.uploadDate == 0L) chapterData.copy(uploadDate = chapterEntry.uploadDate) else chapterData
                // The batch update then looked the stored chapter up again by id.
                chaptersToUpdate.add(newChapterData to chaptersInDb.find { it.id == newChapterData.id }!!)
            }
        }
        return Plan(chaptersToInsert, chaptersToUpdate)
    }

    private fun realUrl(chapter: SChapter) = "https://example.invalid${chapter.url}"

    private fun indexedPlan(
        uniqueChapters: List<SChapter>,
        chaptersInDb: List<ChapterDataClass>,
        mangaId: Int,
        fetchedAt: Long,
        nowMillis: Long,
    ): Plan =
        planChapterList(uniqueChapters, chaptersInDb, mangaId, fetchedAt, nowMillis, ::realUrl).let { plan ->
            Plan(plan.toInsert, plan.toUpdate.map { it.fetched to it.stored })
        }

    private fun stored(
        id: Int,
        url: String,
        random: Random,
    ) = ChapterDataClass(
        id = id,
        url = url,
        name = "Stored $id",
        uploadDate = if (random.nextInt(4) == 0) 0 else 1_700_000_000_000 + id,
        chapterNumber = id.toFloat(),
        scanlator = if (random.nextBoolean()) null else "Group ${random.nextInt(3)}",
        mangaId = 7,
        read = random.nextBoolean(),
        bookmarked = random.nextInt(5) == 0,
        lastPageRead = 0,
        lastReadAt = 0,
        index = id,
        fetchedAt = 1_700_000_000,
        downloaded = random.nextInt(6) == 0,
        pageCount = random.nextInt(-1, 40),
    )

    private fun fetched(
        url: String,
        number: Float,
        random: Random,
        reads: IntArray,
    ) = CountingChapter(url, reads).apply {
        name = "Chapter $number"
        chapter_number = number
        date_upload = if (random.nextInt(3) == 0) 0 else 1_800_000_000_000 + random.nextLong(1_000_000)
        scanlator = if (random.nextBoolean()) null else "Group ${random.nextInt(3)}"
        if (random.nextInt(4) == 0) memo = JsonObject(mapOf("k" to JsonPrimitive(random.nextInt())))
    }

    /**
     * A stored list of [stored] chapters with duplicate urls, and a fetched
     * list (distinct by url, newest first) that keeps most of them,
     * renumbers them, drops some and adds new ones.
     */
    private fun scenario(
        seed: Int,
        stored: Int,
        reads: IntArray = IntArray(1),
    ): Pair<List<SChapter>, List<ChapterDataClass>> {
        val random = Random(seed)
        val inDb =
            (1..stored).map { id ->
                // About one in ten stored chapters repeats an earlier url.
                val url = if (id > 1 && random.nextInt(10) == 0) "/c/${random.nextInt(1, id)}" else "/c/$id"
                stored(id, url, random)
            }
        val kept = inDb.map { it.url }.distinct().filter { random.nextInt(8) != 0 }
        val added = (1..random.nextInt(0, stored / 10 + 2)).map { "/new/$seed/$it" }
        val urls = (kept + added).shuffled(random)
        val fetched = urls.mapIndexed { i, url -> fetched(url, (urls.size - i).toFloat() + random.nextInt(2), random, reads) }
        return fetched to inDb.shuffled(random)
    }

    @Test
    fun `the indexed plan equals the linear plan on large lists with duplicates and renumbering`() {
        listOf(0, 1, 2, 50, 999, 2_000).forEachIndexed { seed, size ->
            val (fetched, inDb) = scenario(seed, size)
            val linear = linearPlan(fetched, inDb, 7, 1_800_000_000, 1_800_000_000_123)
            val indexed = indexedPlan(fetched, inDb, 7, 1_800_000_000, 1_800_000_000_123)

            assertEquals(linear.toInsert, indexed.toInsert, "inserts for $size")
            assertEquals(linear.toUpdate.map { it.first }, indexed.toUpdate.map { it.first }, "updates for $size")
            linear.toUpdate.zip(indexed.toUpdate).forEach { (a, b) -> assertSame(a.second, b.second, "the same stored chapter") }
        }
    }

    @Test
    fun `a duplicate stored url is updated through its first stored chapter`() {
        val random = Random(42)
        val first = stored(10, "/dup", random)
        val second = stored(3, "/dup", random)
        val reads = IntArray(1)
        val plan = planChapterList(listOf(fetched("/dup", 1f, random, reads)), listOf(first, second), 7, 0, 0, ::realUrl)

        assertEquals(listOf(first.id), plan.toUpdate.map { it.stored.id })
        assertSame(first, plan.toUpdate.single().stored)
        assertTrue(plan.toInsert.isEmpty())
    }

    @Test
    fun `two fetched chapters that match one stored chapter update it once, with the last`() {
        val random = Random(7)
        val stored = stored(4, "/same", random)
        val first = MatchedChapter(stored.copy(name = "First match"), stored)
        val last = MatchedChapter(stored.copy(name = "Last match"), stored)

        val other = MatchedChapter(stored.copy(id = 9, name = "Other"), stored.copy(id = 9))
        val rows = ChapterListPlan.lastPerRow(listOf(first, other, last)) { it.stored.id }

        assertEquals(listOf("Other", "Last match"), rows.map { it.fetched.name }, "the last match wins, in its own place")
    }

    @Test
    fun `matching costs a constant number of url reads per fetched chapter`() {
        val linearReads = IntArray(1)
        val (linearFetched, linearDb) = scenario(seed = 9, stored = 1_000, reads = linearReads)
        linearPlan(linearFetched, linearDb, 7, 0, 0)

        val indexedReads = IntArray(1)
        val (fetched, inDb) = scenario(seed = 9, stored = 1_000, reads = indexedReads)
        indexedPlan(fetched, inDb, 7, 0, 0)

        // The linear search read a fetched url once per stored chapter it
        // passed: quadratic in the list sizes.
        assertTrue(linearReads[0] > fetched.size * 100, "linear: ${linearReads[0]} reads for ${fetched.size} chapters")
        // Indexed: one lookup and one copy per fetched chapter, plus the realUrl callback.
        assertTrue(indexedReads[0] <= fetched.size * 3, "indexed: ${indexedReads[0]} reads for ${fetched.size} chapters")
    }

    @Test
    fun `an unchanged chapter has unchanged columns and a changed one does not`() {
        val random = Random(1)
        val chapter = stored(5, "/c/5", random).copy(downloaded = true, pageCount = 12, realUrl = "https://example.invalid/c/5")
        val same = ChapterListColumns.updated(chapter, chapter, downloadPreserved = true)
        assertEquals(ChapterListColumns.stored(chapter), same)

        assertTrue(ChapterListColumns.updated(chapter.copy(index = 6), chapter, true) != ChapterListColumns.stored(chapter))
        assertTrue(ChapterListColumns.updated(chapter.copy(name = "Renamed"), chapter, true) != ChapterListColumns.stored(chapter))
        val lost = ChapterListColumns.updated(chapter, chapter, downloadPreserved = false)
        assertEquals(false, lost.downloaded)
        assertEquals(-1, lost.pageCount)
        val ab = JsonObject(mapOf("a" to JsonPrimitive(1), "b" to JsonPrimitive(2)))
        val ba = JsonObject(mapOf("b" to JsonPrimitive(2), "a" to JsonPrimitive(1)))
        assertTrue(
            ChapterListColumns.updated(chapter.copy(memo = ba), chapter.copy(memo = ab), true) !=
                ChapterListColumns.stored(chapter.copy(memo = ab)),
            "a memo is compared as the text the column stores",
        )
        assertEquals(
            ChapterListColumns.stored(chapter.copy(chapterNumber = 0f)),
            ChapterListColumns.updated(chapter.copy(chapterNumber = -0f), chapter.copy(chapterNumber = 0f), true),
            "-0.0 is compared as the 0.0 H2 keeps",
        )
    }
}
