package suwayomi.tachidesk.manga.impl.backup.proto.handlers

import app.komu.covers.CoverCacheWriter
import app.komu.covers.SyntheticCovers.art
import app.komu.covers.SyntheticCovers.cropped
import app.komu.covers.SyntheticCovers.jpeg
import com.sun.net.httpserver.HttpServer
import eu.kanade.tachiyomi.source.local.LocalSource
import kotlinx.coroutines.runBlocking
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insertAndGetId
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.Manga
import suwayomi.tachidesk.manga.impl.backup.BackupFlags
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupExport
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupImport
import suwayomi.tachidesk.manga.impl.backup.proto.SyncRestoreMode
import suwayomi.tachidesk.manga.impl.backup.proto.models.Backup
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.server.ApplicationDirs
import suwayomi.tachidesk.test.ApplicationTest
import uy.kohesive.injekt.injectLazy
import java.io.ByteArrayOutputStream
import java.io.File
import java.net.InetAddress
import java.net.InetSocketAddress
import java.util.UUID
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream

class BackupRestoreCoverTest : ApplicationTest() {
    private val applicationDirs: ApplicationDirs by injectLazy()

    private val flags =
        BackupFlags(
            includeManga = true,
            includeCategories = false,
            includeChapters = false,
            includeTracking = false,
            includeHistory = false,
            includeClientData = false,
            includeServerSettings = false,
        )

    private val originalThumbnailUrl = "https://example.test/cover-original.jpg"
    private val updatedThumbnailUrl = "https://example.test/cover-updated.jpg"
    private val oldVersion = 1_700_000_000L

    @Test
    fun `keeps cached covers and fetch timestamp when backup has unchanged thumbnail url`() =
        runBlocking {
            withFixture { fixture ->
                val files = cachedCovers(fixture.mangaId)
                val backup = export()

                restore(backup)

                assertTrue(files.all { it.exists() }, "unchanged cover must stay cached")
                assertEquals(oldVersion, stored(fixture.mangaId)[MangaTable.thumbnailUrlLastFetched])
            }
        }

    @Test
    fun `keeps cached covers when backup omits thumbnail url`() =
        runBlocking {
            withFixture { fixture ->
                val files = cachedCovers(fixture.mangaId)
                val backup =
                    export().let { exported ->
                        exported.copy(
                            backupManga =
                                exported.backupManga.map {
                                    if (it.url == fixture.mangaUrl) it.copy(thumbnailUrl = null) else it
                                },
                        )
                    }

                restore(backup)

                assertTrue(files.all { it.exists() }, "null thumbnailUrl in backup must not wipe cached covers")
                assertEquals(originalThumbnailUrl, stored(fixture.mangaId)[MangaTable.thumbnail_url])
                assertEquals(oldVersion, stored(fixture.mangaId)[MangaTable.thumbnailUrlLastFetched])
            }
        }

    @Test
    fun `keeps cached covers as stale and bumps timestamp when thumbnail url changes`() =
        runBlocking {
            withFixture { fixture ->
                val files = cachedCovers(fixture.mangaId)
                val backup =
                    export().let { exported ->
                        exported.copy(
                            backupManga =
                                exported.backupManga.map {
                                    if (it.url == fixture.mangaUrl) it.copy(thumbnailUrl = updatedThumbnailUrl) else it
                                },
                        )
                    }

                restore(backup)

                // Komu (upstream #2417): kept until the new cover has been fetched; the bumped
                // timestamp makes them stale, so the next request refreshes them.
                assertTrue(files.all { it.exists() }, "a changed cover url must not delete cached covers")
                val row = stored(fixture.mangaId)
                assertEquals(updatedThumbnailUrl, row[MangaTable.thumbnail_url])
                assertTrue(row[MangaTable.thumbnailUrlLastFetched] > oldVersion)
            }
        }

    @Test
    fun `the next request after a changed cover url replaces the kept cover with the new one`() =
        runBlocking {
            val newCover = jpeg(cropped(art(seed = 41), 175, 238))
            val server =
                HttpServer.create(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0).apply {
                    createContext("/cover-updated.jpg") { exchange ->
                        exchange.responseHeaders.add("Content-Type", "image/jpeg")
                        exchange.sendResponseHeaders(200, newCover.size.toLong())
                        exchange.responseBody.use { it.write(newCover) }
                        exchange.close()
                    }
                    start()
                }
            val reachableUrl = "http://127.0.0.1:${server.address.port}/cover-updated.jpg"
            try {
                // An extension that is not installed (yet): the restore must still bring its new cover.
                withFixture(sourceId = UNINSTALLED_SOURCE_ID) { fixture ->
                    val files = cachedCovers(fixture.mangaId)
                    val backup =
                        export().let { exported ->
                            exported.copy(
                                backupManga =
                                    exported.backupManga.map {
                                        if (it.url == fixture.mangaUrl) it.copy(thumbnailUrl = reachableUrl) else it
                                    },
                            )
                        }

                    restore(backup)

                    files.forEach {
                        assertTrue(it.exists(), "${it.path} is kept until the new cover is fetched")
                        assertEquals(CoverCacheWriter.STALE_MODIFIED, it.lastModified(), "${it.path} is superseded")
                    }
                    val (stream, _) = Manga.getMangaThumbnail(fixture.mangaId)
                    assertArrayEquals(newCover, stream.use { it.readAllBytes() })
                    assertArrayEquals(newCover, File(applicationDirs.thumbnailDownloadsRoot, "${fixture.mangaId}.jpg").readBytes())
                    CoverCacheWriter.refreshBackoff.succeeded(fixture.mangaId)
                }
            } finally {
                server.stop(0)
            }
        }

    @Test
    fun `keeps cached covers in ADOPT mode when local manga version is newer`() =
        runBlocking {
            withFixture(version = 10L) { fixture ->
                val files = cachedCovers(fixture.mangaId)
                val backup =
                    export().let { exported ->
                        exported.copy(
                            backupManga =
                                exported.backupManga.map {
                                    if (it.url == fixture.mangaUrl) {
                                        it.copy(thumbnailUrl = updatedThumbnailUrl, version = 5L)
                                    } else {
                                        it
                                    }
                                },
                        )
                    }

                restore(backup, syncMode = SyncRestoreMode.ADOPT)

                assertTrue(files.all { it.exists() }, "keepLocalManga must preserve local covers")
                assertEquals(originalThumbnailUrl, stored(fixture.mangaId)[MangaTable.thumbnail_url])
                assertEquals(oldVersion, stored(fixture.mangaId)[MangaTable.thumbnailUrlLastFetched])
            }
        }

    @Test
    fun `clears stale covers and sets fetch timestamp when restoring a new manga`() =
        runBlocking {
            withFixture { fixture ->
                val backup = export()
                transaction { MangaTable.deleteWhere { MangaTable.id eq fixture.mangaId } }

                restore(backup)

                val restored =
                    transaction {
                        MangaTable.selectAll().where { MangaTable.url eq fixture.mangaUrl }.single()
                    }
                val restoredId = restored[MangaTable.id].value
                try {
                    assertTrue(restored[MangaTable.thumbnailUrlLastFetched] > 0)
                    assertFalse(File(applicationDirs.tempThumbnailCacheRoot, "$restoredId.jpg").exists())
                } finally {
                    transaction { MangaTable.deleteWhere { MangaTable.id eq restoredId } }
                }
            }
        }

    private data class Fixture(
        val mangaId: Int,
        val mangaUrl: String,
    )

    private suspend fun withFixture(
        version: Long = 1L,
        sourceId: Long = LocalSource.ID,
        block: suspend (Fixture) -> Unit,
    ) {
        val unique = UUID.randomUUID().toString()
        val mangaUrl = "cover-restore/$unique"
        val mangaId =
            transaction {
                MangaTable
                    .insertAndGetId {
                        it[url] = mangaUrl
                        it[title] = "Cover fixture $unique"
                        it[sourceReference] = sourceId
                        it[thumbnail_url] = originalThumbnailUrl
                        it[thumbnailUrlLastFetched] = oldVersion
                        it[inLibrary] = true
                        it[MangaTable.version] = version
                    }.value
            }
        val fixture = Fixture(mangaId, mangaUrl)
        try {
            block(fixture)
        } finally {
            transaction {
                MangaTable.deleteWhere { MangaTable.id eq fixture.mangaId }
            }
            listOf(applicationDirs.tempThumbnailCacheRoot, applicationDirs.thumbnailDownloadsRoot).forEach {
                File(it, "${fixture.mangaId}.jpg").delete()
            }
        }
    }

    private fun cachedCovers(mangaId: Int): List<File> =
        listOf(applicationDirs.tempThumbnailCacheRoot, applicationDirs.thumbnailDownloadsRoot).map { dir ->
            File(dir).mkdirs()
            File(dir, "$mangaId.jpg").apply { writeText("cover") }
        }

    private fun stored(mangaId: Int) = transaction { MangaTable.selectAll().where { MangaTable.id eq mangaId }.single() }

    private fun export(): Backup =
        ProtoBackupExport.createBackup(flags).use { input ->
            GZIPInputStream(input).use {
                ProtoBackupExport.parser.decodeFromByteArray(Backup.serializer(), it.readBytes())
            }
        }

    private suspend fun restore(
        backup: Backup,
        syncMode: SyncRestoreMode = SyncRestoreMode.NONE,
    ) {
        val encoded = ProtoBackupExport.parser.encodeToByteArray(Backup.serializer(), backup)
        val bytes =
            if (syncMode.isSync) {
                encoded
            } else {
                ByteArrayOutputStream()
                    .also { output ->
                        GZIPOutputStream(output).use { it.write(encoded) }
                    }.toByteArray()
            }
        val restoreId = UUID.randomUUID().toString()
        ProtoBackupImport.restoreLegacy(bytes.inputStream(), restoreId, flags, syncMode)
        assertEquals(ProtoBackupImport.BackupRestoreState.Success, ProtoBackupImport.getRestoreState(restoreId))
    }

    private companion object {
        const val UNINSTALLED_SOURCE_ID = 7_310_000_000_000_002L
    }
}
