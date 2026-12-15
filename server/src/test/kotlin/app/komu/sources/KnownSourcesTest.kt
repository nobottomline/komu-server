package app.komu.sources

import eu.kanade.tachiyomi.source.local.LocalSource
import io.javalin.Javalin
import io.javalin.apibuilder.ApiBuilder.path
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.eclipse.jetty.server.ServerConnector
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.insertAndGetId
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import suwayomi.tachidesk.manga.impl.backup.BackupFlags
import suwayomi.tachidesk.manga.impl.backup.proto.handlers.BackupSourceHandler
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.model.dataclass.ContentWarning
import suwayomi.tachidesk.manga.model.table.ExtensionStoreEntryTable
import suwayomi.tachidesk.manga.model.table.ExtensionStoreSourceTable
import suwayomi.tachidesk.manga.model.table.ExtensionStoreTable
import suwayomi.tachidesk.manga.model.table.ExtensionTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.SourceTable
import suwayomi.tachidesk.server.JavalinSetup
import suwayomi.tachidesk.server.user.UnauthorizedException
import suwayomi.tachidesk.server.user.UserType
import suwayomi.tachidesk.test.ApplicationTest
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.UUID

/**
 * `GET /api/v1/komu/sources/known` and the backup's source names: the
 * installed extensions' sources, including one whose JAR cannot load, and
 * the extension stores' listings of the uninstalled sources the user's
 * manga refer to, each id once.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KnownSourcesTest : ApplicationTest() {
    private var extensionId = 0

    @BeforeEach
    fun insertFixture() {
        transaction {
            // An installed extension whose JAR is missing: its source is in SourceTable
            // but `/api/v1/source/list` skips it because it cannot load.
            extensionId =
                ExtensionTable
                    .insertAndGetId {
                        it[apkName] = "known-sources-broken.apk"
                        it[name] = "Broken Reader"
                        it[pkgName] = BROKEN_PKG
                        it[versionName] = "1.4.2"
                        it[versionCode] = 2
                        it[extensionLib] = "1.4"
                        it[apkUrl] = "https://store.invalid/known-sources-broken.apk"
                        it[lang] = "en"
                        it[contentWarning] = ContentWarning.SAFE.ordinal
                        it[isInstalled] = true
                    }.value
            SourceTable.insert {
                it[id] = BROKEN_SOURCE
                it[name] = "Broken Reader"
                it[lang] = "en"
                it[extension] = extensionId
            }
            SourceTable.insert {
                it[id] = BLANK_SOURCE
                it[name] = " "
                it[lang] = "en"
                it[extension] = extensionId
            }
            // A record named by its bare id, as a source without a name is shown.
            SourceTable.insert {
                it[id] = NUMERIC_SOURCE
                it[name] = NUMERIC_SOURCE.toString()
                it[lang] = "en"
                it[extension] = extensionId
            }
            ExtensionStoreTable.insert {
                it[indexUrl] = STORE_URL
                it[name] = "Known sources store"
                it[badgeLabel] = "KS"
                it[signingKey] = "k".repeat(64)
                it[contactWebsite] = "https://store.invalid"
            }
            val entry =
                ExtensionStoreEntryTable.insertAndGetId {
                    it[storeIndexUrl] = STORE_URL
                    it[signingKey] = "k".repeat(64)
                    it[snapshotToken] = UUID.randomUUID().toString()
                    it[name] = "Gone Scans"
                    it[pkgName] = GONE_PKG
                    it[apkUrl] = "https://store.invalid/gone.apk"
                    it[iconUrl] = "https://store.invalid/gone.png"
                    it[extensionLib] = "1.4"
                    it[versionCode] = 9
                    it[versionName] = "1.4.9"
                    it[lang] = "ru"
                    it[contentWarning] = ContentWarning.NSFW.ordinal
                }
            listOf(
                GONE_SOURCE to "Gone Scans",
                BROKEN_SOURCE to "Broken Reader (store listing)",
                BLANK_STORE_SOURCE to "",
                BLANK_SOURCE to "Blank Record Scans",
                NUMERIC_SOURCE to NUMERIC_SOURCE.toString(),
                UNREFERENCED_SOURCE to "Unrelated Scans",
            ).forEach { (sourceId, sourceName) ->
                ExtensionStoreSourceTable.insert {
                    it[ExtensionStoreSourceTable.entry] = entry
                    it[ExtensionStoreSourceTable.sourceId] = sourceId
                    it[ExtensionStoreSourceTable.name] = sourceName
                    it[ExtensionStoreSourceTable.lang] = "ru"
                    it[homeUrl] = "https://gone.invalid"
                    it[ExtensionStoreSourceTable.contentWarning] = ContentWarning.NSFW.ordinal
                }
            }
            // The user's manga refer to these sources; UNREFERENCED_SOURCE is only a store listing.
            listOf(GONE_SOURCE, BLANK_SOURCE, BLANK_STORE_SOURCE, NUMERIC_SOURCE, UNKNOWN_SOURCE).forEach { sourceId ->
                MangaTable.insert {
                    it[url] = "known-sources/$sourceId"
                    it[title] = "Known sources fixture $sourceId"
                    it[sourceReference] = sourceId
                }
            }
        }
    }

    @AfterEach
    fun deleteFixture() {
        transaction {
            MangaTable.deleteWhere { MangaTable.sourceReference inList fixtureSources }
            ExtensionStoreSourceTable.deleteWhere { ExtensionStoreSourceTable.sourceId inList fixtureSources }
            ExtensionStoreEntryTable.deleteWhere { ExtensionStoreEntryTable.storeIndexUrl eq STORE_URL }
            ExtensionStoreTable.deleteWhere { ExtensionStoreTable.indexUrl eq STORE_URL }
            SourceTable.deleteWhere { SourceTable.id inList fixtureSources }
            ExtensionTable.deleteWhere { ExtensionTable.id eq extensionId }
        }
    }

    private val fixtureSources =
        listOf(BROKEN_SOURCE, BLANK_SOURCE, GONE_SOURCE, BLANK_STORE_SOURCE, UNKNOWN_SOURCE, NUMERIC_SOURCE, UNREFERENCED_SOURCE)

    @Test
    fun `lists unloadable installed sources and uninstalled store sources once each`() {
        val all = KnownSources.list()
        assertEquals(all.size, all.map { it.id }.toSet().size, "every id once")
        val ours = all.filter { it.id.toLong() in fixtureSources }.associateBy { it.id.toLong() }
        assertEquals(
            setOf(BROKEN_SOURCE, GONE_SOURCE, BLANK_SOURCE),
            ours.keys,
            "blank and bare-id names are left out, and store listings no manga refers to",
        )

        val broken = ours.getValue(BROKEN_SOURCE)
        assertEquals("Broken Reader", broken.name, "the installed record wins over the store listing")
        assertEquals("Broken Reader (EN)", broken.displayName)
        assertEquals("en", broken.lang)
        assertTrue(broken.isInstalled)
        assertEquals(BROKEN_PKG, broken.extPkgName)
        assertFalse(broken.isNsfw)

        val gone = ours.getValue(GONE_SOURCE)
        assertEquals("Gone Scans", gone.name)
        assertEquals("Gone Scans (RU)", gone.displayName)
        assertFalse(gone.isInstalled)
        assertEquals(GONE_PKG, gone.extPkgName)
        assertTrue(gone.isNsfw)

        val blank = ours.getValue(BLANK_SOURCE)
        assertEquals("Blank Record Scans", blank.name, "a record without a usable name falls back to its store listing")
        assertFalse(blank.isInstalled)
        assertEquals(GONE_PKG, blank.extPkgName)

        val sorted =
            all.sortedWith(
                compareBy<KnownSources.KnownSource, String>(String.CASE_INSENSITIVE_ORDER) { it.name }
                    .thenBy { it.lang }
                    .thenBy { it.id.toLong() },
            )
        assertEquals(sorted, all, "deterministic order")
    }

    @Test
    fun `the local source is listed under its plain name`() {
        val local = KnownSources.list().single { it.id == LocalSource.ID.toString() }
        assertEquals(LocalSource.NAME, local.name)
        assertEquals(LocalSource.NAME, local.displayName, "no internal language marker in the label")
    }

    @Test
    fun `the route answers the list to a user and 401 to a visitor`() {
        val server =
            Javalin.start { config ->
                config.jetty.modifyServer { jetty ->
                    jetty.addConnector(
                        ServerConnector(jetty).apply {
                            host = "127.0.0.1"
                            port = 0
                        },
                    )
                }
                config.routes.before { context ->
                    val user = if (context.header(TEST_USER_HEADER) != null) UserType.Admin(1) else UserType.Visitor
                    context.attribute(JavalinSetup.Attribute.TachideskUser.name, user)
                }
                config.routes.exception(UnauthorizedException::class.java) { _, context -> context.status(401) }
                config.routes.apiBuilder { path("api/v1/") { KomuSourcesController.register() } }
            }
        try {
            val endpoint = URI("http://127.0.0.1:${server.port()}/api/v1/komu/sources/known")
            val client = HttpClient.newHttpClient()
            val visitor = client.send(HttpRequest.newBuilder(endpoint).GET().build(), HttpResponse.BodyHandlers.ofString())
            assertEquals(401, visitor.statusCode())
            assertFalse(GONE_SOURCE.toString() in visitor.body())

            val user =
                client.send(
                    HttpRequest
                        .newBuilder(endpoint)
                        .header(TEST_USER_HEADER, "1")
                        .GET()
                        .build(),
                    HttpResponse.BodyHandlers.ofString(),
                )
            assertEquals(200, user.statusCode())
            val contentType = user.headers().firstValue("Content-Type").orElse("")
            assertTrue(contentType.startsWith("application/json"), contentType)
            val ids =
                Json
                    .parseToJsonElement(user.body())
                    .jsonArray
                    .map { it.jsonObject["id"]!!.jsonPrimitive.content }
            assertTrue(GONE_SOURCE.toString() in ids)
            assertFalse(UNREFERENCED_SOURCE.toString() in ids)
        } finally {
            server.stop()
        }
    }

    @Test
    fun `the endpoint body writes every field with string ids`() {
        val body = KomuSourcesController.encode(KnownSources.list())
        val gone =
            Json
                .parseToJsonElement(body)
                .jsonArray
                .map { it.jsonObject }
                .single { it["id"]!!.jsonPrimitive.content == GONE_SOURCE.toString() }
        assertTrue(gone["id"]!!.jsonPrimitive.isString)
        assertEquals(
            setOf("id", "name", "lang", "displayName", "isInstalled", "extPkgName", "isNsfw"),
            gone.keys,
        )
        assertEquals("false", gone["isInstalled"]!!.jsonPrimitive.content)
        val withoutPackage = KomuSourcesController.encode(listOf(KnownSources.list().first().copy(extPkgName = null)))
        assertEquals(
            JsonNull,
            Json
                .parseToJsonElement(withoutPackage)
                .jsonArray
                .single()
                .jsonObject["extPkgName"],
        )
    }

    @Test
    fun `a backup names sources missing from SourceTable after their store listing`() {
        val flags =
            BackupFlags(
                includeManga = true,
                includeCategories = false,
                includeChapters = false,
                includeTracking = false,
                includeHistory = false,
                includeClientData = false,
                includeServerSettings = false,
            )
        val sources =
            BackupSourceHandler.backup(
                listOf(BROKEN_SOURCE, GONE_SOURCE, UNKNOWN_SOURCE, GONE_SOURCE, BLANK_SOURCE, NUMERIC_SOURCE)
                    .map { BackupManga(source = it) },
                flags,
            )

        assertEquals(
            listOf(
                BROKEN_SOURCE to "Broken Reader",
                GONE_SOURCE to "Gone Scans",
                UNKNOWN_SOURCE to "",
                // A blank record falls back to the store listing; with no usable name anywhere the record's own is kept.
                BLANK_SOURCE to "Blank Record Scans",
                NUMERIC_SOURCE to NUMERIC_SOURCE.toString(),
            ),
            sources.map { it.sourceId to it.name },
        )
    }

    private companion object {
        const val BROKEN_SOURCE = 9_200_000_000_000_001L
        const val BLANK_SOURCE = 9_200_000_000_000_002L
        const val GONE_SOURCE = 9_200_000_000_000_003L
        const val BLANK_STORE_SOURCE = 9_200_000_000_000_004L
        const val UNKNOWN_SOURCE = 9_200_000_000_000_005L
        const val NUMERIC_SOURCE = 9_200_000_000_000_006L
        const val UNREFERENCED_SOURCE = 9_200_000_000_000_007L
        const val TEST_USER_HEADER = "X-Known-Sources-Test-User"
        const val BROKEN_PKG = "app.komu.test.knownsources.broken"
        const val GONE_PKG = "app.komu.test.knownsources.gone"
        const val STORE_URL = "https://store.invalid/known-sources/index.min.json"
    }
}
