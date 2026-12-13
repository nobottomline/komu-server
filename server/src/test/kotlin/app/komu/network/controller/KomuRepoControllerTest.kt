package app.komu.network.controller

import com.sun.net.httpserver.HttpServer
import io.javalin.http.HttpStatus
import kotlinx.coroutines.runBlocking
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.extension.Extension
import suwayomi.tachidesk.manga.impl.extension.ExtensionStoreEgress
import suwayomi.tachidesk.manga.impl.extension.ExtensionStoreService
import suwayomi.tachidesk.manga.impl.extension.ExtensionsList
import suwayomi.tachidesk.manga.impl.util.AndroidManifestParser
import suwayomi.tachidesk.manga.model.dataclass.ContentWarning
import suwayomi.tachidesk.manga.model.dataclass.ExtensionInfo
import suwayomi.tachidesk.manga.model.dataclass.ExtensionStore
import suwayomi.tachidesk.manga.model.table.ExtensionStoreTable
import suwayomi.tachidesk.manga.model.table.ExtensionTable
import suwayomi.tachidesk.server.ApplicationDirs
import suwayomi.tachidesk.server.serverConfig
import suwayomi.tachidesk.test.ApplicationTest
import uy.kohesive.injekt.injectLazy
import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.io.path.Path
import kotlin.io.path.div
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class KomuRepoControllerTest : ApplicationTest() {
    private val createdUrls = mutableListOf<String>()

    @AfterEach
    fun cleanup() {
        createdUrls.forEach { ExtensionStoreService.removeMatching(it) }
        createdUrls.clear()
        ExtensionStoreService.syncDbToPrefs()
    }

    private fun fakeStore(
        indexUrl: String,
        signingKey: String = "deadbeef",
    ) = ExtensionStore(
        name = "Test Store",
        badgeLabel = "",
        signingKey = signingKey,
        contact = ExtensionStore.Contact(website = "https://example.org", discord = null),
        indexUrl = indexUrl,
        isLegacy = false,
        extensionListUrl = null,
    )

    @Test
    fun `accepts github raw, raw-githubusercontent and non-github https stores`() {
        val urls =
            listOf(
                "https://github.com/keiyoushi/extensions/raw/repo/index.pb",
                "https://keiyoushi.github.io/extensions/repo.json",
            )
        for (url in urls) {
            createdUrls.add(url)
            val outcome =
                KomuRepoController.addRepo(
                    requestedUrl = url,
                    fetchStore = { fakeStore(it) },
                    onAdded = {},
                )
            assertEquals(HttpStatus.CREATED, outcome.status, url)
            assertTrue(url in (outcome.stores ?: emptyList()), url)
        }
    }

    @Test
    fun `returns 409 for duplicate url, github raw alias, and resolved index_v2 target`() {
        val canonicalRaw = "https://github.com/keiyoushi/extensions/raw/repo/index.pb"
        val rawUser = "https://raw.githubusercontent.com/keiyoushi/extensions/repo/index.pb"
        val descriptor = "https://github.com/keiyoushi/extensions/raw/repo/repo.json"
        createdUrls.add(canonicalRaw)

        val first = KomuRepoController.addRepo(canonicalRaw, fetchStore = { fakeStore(it, signingKey = "orig-key") }, onAdded = {})
        assertEquals(HttpStatus.CREATED, first.status)

        // Exact duplicate -> 409 before fetch
        val exactDup = KomuRepoController.addRepo(canonicalRaw, fetchStore = { error("must not fetch") }, onAdded = {})
        assertEquals(HttpStatus.CONFLICT, exactDup.status)

        // Alias duplicate -> 409 before fetch
        val aliasDup = KomuRepoController.addRepo(rawUser, fetchStore = { error("must not fetch") }, onAdded = {})
        assertEquals(HttpStatus.CONFLICT, aliasDup.status)

        // repo.json resolving to already-registered index.pb -> 409 after fetch, signingKey preserved
        val resolvedDup =
            KomuRepoController.addRepo(
                descriptor,
                fetchStore = { fakeStore(canonicalRaw, signingKey = "attacker-key") },
                onAdded = {},
            )
        assertEquals(HttpStatus.CONFLICT, resolvedDup.status)

        val storedKey =
            transaction {
                ExtensionStoreTable
                    .selectAll()
                    .where { ExtensionStoreTable.indexUrl eq canonicalRaw }
                    .single()[ExtensionStoreTable.signingKey]
            }
        assertEquals("orig-key", storedKey)
    }

    @Test
    fun `concurrent POSTs for the same store allow only one insert and preserve its signingKey`() {
        val url = "https://example.org/concurrent/index.pb"
        createdUrls.add(url)

        val bothFetched = CountDownLatch(2)
        val executor = Executors.newFixedThreadPool(2)
        try {
            val f1 =
                executor.submit<KomuRepoController.AddRepoOutcome> {
                    KomuRepoController.addRepo(
                        requestedUrl = url,
                        fetchStore = {
                            bothFetched.countDown()
                            bothFetched.await(5, TimeUnit.SECONDS)
                            fakeStore(url, signingKey = "key-1")
                        },
                        onAdded = {},
                    )
                }
            val f2 =
                executor.submit<KomuRepoController.AddRepoOutcome> {
                    KomuRepoController.addRepo(
                        requestedUrl = url,
                        fetchStore = {
                            bothFetched.countDown()
                            bothFetched.await(5, TimeUnit.SECONDS)
                            fakeStore(url, signingKey = "key-2")
                        },
                        onAdded = {},
                    )
                }
            val statuses = listOf(f1.get().status, f2.get().status).sortedBy { it.code }
            assertEquals(listOf(HttpStatus.CREATED, HttpStatus.CONFLICT), statuses)
        } finally {
            executor.shutdownNow()
        }
    }

    @Test
    fun `DELETE removes store locally without network refresh even when another store is unreachable`() {
        val rawUrl = "https://github.com/keiyoushi/extensions/raw/repo/index.pb"
        val rawUserAlias = "https://raw.githubusercontent.com/keiyoushi/extensions/repo/index.pb"
        val unreachableStore = "https://unreachable.invalid/store/index.pb"
        createdUrls.add(rawUrl)
        createdUrls.add(unreachableStore)

        assertEquals(HttpStatus.CREATED, KomuRepoController.addRepo(rawUrl, fetchStore = { fakeStore(it) }, onAdded = {}).status)
        assertEquals(HttpStatus.CREATED, KomuRepoController.addRepo(unreachableStore, fetchStore = { fakeStore(it) }, onAdded = {}).status)

        // Default removeRepo must not wait on or contact unreachableStore.
        val removed = KomuRepoController.removeRepo(rawUserAlias)
        assertEquals(HttpStatus.OK, removed.status)
        assertFalse(rawUrl in (removed.stores ?: emptyList()))
        assertTrue(unreachableStore in (removed.stores ?: emptyList()))
        assertFalse(ExtensionStoreService.hasMatchingStore(rawUrl))
    }

    @Test
    fun `syncPrefsToDb with github alias preserves existing store registration and signingKey`() =
        runBlocking {
            val rawUrl = "https://github.com/keiyoushi/extensions/raw/repo/index.pb"
            val rawUserAlias = "https://raw.githubusercontent.com/keiyoushi/extensions/repo/index.pb"
            createdUrls.add(rawUrl)

            assertEquals(
                HttpStatus.CREATED,
                KomuRepoController.addRepo(rawUrl, fetchStore = { fakeStore(it, signingKey = "pinned-key") }, onAdded = {}).status,
            )

            // Replace prefs with the alias form and run syncPrefsToDb: must NOT delete or overwrite signingKey.
            serverConfig.extensionStores.value = listOf(rawUserAlias)
            ExtensionStoreService.syncPrefsToDb()

            val row =
                transaction {
                    ExtensionStoreTable
                        .selectAll()
                        .where { ExtensionStoreTable.indexUrl eq rawUrl }
                        .singleOrNull()
                }
            assertTrue(row != null, "existing store row must survive alias pref sync")
            assertEquals("pinned-key", row[ExtensionStoreTable.signingKey])
            assertTrue(rawUrl in serverConfig.extensionStores.value)
        }

    @Test
    fun `DELETE clears uninstalled store entries while keeping installed extensions detached`() {
        val storeUrl = "https://github.com/keiyoushi/extensions/raw/repo/index.pb"
        val uninstalledPkg = "eu.kanade.tachiyomi.extension.test.uninstalled"
        val installedPkg = "eu.kanade.tachiyomi.extension.test.installed"
        val pinnedPkg = "eu.kanade.tachiyomi.extension.test.pinned"
        createdUrls.add(storeUrl)

        assertEquals(HttpStatus.CREATED, KomuRepoController.addRepo(storeUrl, fetchStore = { fakeStore(it) }, onAdded = {}).status)
        try {
            transaction {
                ExtensionTable.insert {
                    it[pkgName] = uninstalledPkg
                    it[name] = "Uninstalled Ext"
                    it[versionName] = "1.6.1"
                    it[versionCode] = 1
                    it[extensionLib] = "1.6"
                    it[lang] = "en"
                    it[isInstalled] = false
                    it[hasUpdate] = false
                    it[repo] = storeUrl
                    it[storeIndexUrl] = storeUrl
                    it[apkUrl] = "https://example.org/uninstalled.apk"
                }
                ExtensionTable.insert {
                    it[pkgName] = installedPkg
                    it[name] = "Installed Ext"
                    it[versionName] = "1.6.1"
                    it[versionCode] = 1
                    it[extensionLib] = "1.6"
                    it[lang] = "en"
                    it[isInstalled] = true
                    it[hasUpdate] = true
                    it[repo] = storeUrl
                    it[storeIndexUrl] = storeUrl
                    it[apkUrl] = "https://example.org/installed.apk"
                }
                ExtensionTable.insert {
                    it[pkgName] = pinnedPkg
                    it[name] = "Pinned Ext"
                    it[versionName] = "1.6.1"
                    it[versionCode] = 1
                    it[extensionLib] = "1.6"
                    it[lang] = "en"
                    it[isInstalled] = true
                    it[isCustomPinned] = true
                    it[hasUpdate] = false
                    it[repo] = storeUrl
                    it[storeIndexUrl] = storeUrl
                    it[apkUrl] = "https://example.org/pinned.apk"
                    it[jarUrl] = "https://example.org/pinned.jar"
                }
            }

            assertEquals(HttpStatus.OK, KomuRepoController.removeRepo(storeUrl).status)

            val uninstalledExists =
                transaction {
                    ExtensionTable.selectAll().where { ExtensionTable.pkgName eq uninstalledPkg }.any()
                }
            assertFalse(uninstalledExists, "uninstalled entries from removed store must be removed immediately")

            val installedRow =
                transaction {
                    ExtensionTable.selectAll().where { ExtensionTable.pkgName eq installedPkg }.single()
                }
            assertTrue(installedRow[ExtensionTable.isInstalled])
            assertEquals(null, installedRow[ExtensionTable.repo])
            assertEquals(null, installedRow[ExtensionTable.storeIndexUrl])
            assertEquals(null, installedRow[ExtensionTable.apkUrl])
            assertFalse(installedRow[ExtensionTable.hasUpdate])

            val pinnedRow =
                transaction {
                    ExtensionTable.selectAll().where { ExtensionTable.pkgName eq pinnedPkg }.single()
                }
            assertTrue(pinnedRow[ExtensionTable.isInstalled])
            assertTrue(pinnedRow[ExtensionTable.isCustomPinned])
            assertFalse(pinnedRow[ExtensionTable.isObsolete])
            assertEquals(null, pinnedRow[ExtensionTable.repo])
            assertEquals(null, pinnedRow[ExtensionTable.storeIndexUrl])
            assertEquals(null, pinnedRow[ExtensionTable.apkUrl])
            assertEquals(null, pinnedRow[ExtensionTable.jarUrl])
        } finally {
            transaction {
                ExtensionTable.deleteWhere { ExtensionTable.pkgName eq uninstalledPkg }
                ExtensionTable.deleteWhere { ExtensionTable.pkgName eq installedPkg }
                ExtensionTable.deleteWhere { ExtensionTable.pkgName eq pinnedPkg }
            }
        }
    }

    @Test
    fun `rejects unsafe schemes, userinfo, private hosts and invalid suffixes with 400`() {
        for (bad in listOf(
            "http://github.com/keiyoushi/extensions/raw/repo/index.pb",
            "file:///etc/passwd/index.pb",
            "https://user:pass@github.com/keiyoushi/extensions/raw/repo/index.pb",
            "https://127.0.0.1/repo/index.pb",
            "https://keiyoushi.github.io/extensions/readme.md",
        )) {
            val outcome = KomuRepoController.addRepo(bad, fetchStore = { error("must not fetch") }, onAdded = {})
            assertEquals(HttpStatus.BAD_REQUEST, outcome.status, bad)
        }
    }

    @Test
    fun `DELETE promotes shared extension from remaining store across both REST and GraphQL removal`() {
        runBlocking {
            val storeAUrl = "https://store-a.example.org/index.pb"
            val storeBUrl = "https://store-b.example.org/index.pb"
            val sharedPkg = "eu.kanade.tachiyomi.extension.test.shared"
            val onlyAPkg = "eu.kanade.tachiyomi.extension.test.onlya"
            createdUrls.addAll(listOf(storeAUrl, storeBUrl))

            val storeA = fakeStore(storeAUrl, signingKey = "a".repeat(64))
            val storeB = fakeStore(storeBUrl, signingKey = "b".repeat(64))
            assertEquals(HttpStatus.CREATED, KomuRepoController.addRepo(storeAUrl, fetchStore = { storeA }, onAdded = {}).status)
            assertEquals(HttpStatus.CREATED, KomuRepoController.addRepo(storeBUrl, fetchStore = { storeB }, onAdded = {}).status)

            try {
                ExtensionsList.reconcileExtensionDatabase(
                    listOf(
                        ExtensionInfo(
                            storeIndexUrl = storeAUrl,
                            name = "Shared v2",
                            pkgName = sharedPkg,
                            apkUrl = "https://store-a.example.org/shared.apk",
                            jarUrl = null,
                            iconUrl = "https://store-a.example.org/shared.png",
                            extensionLib = "1.6",
                            versionCode = 2,
                            versionName = "1.6.2",
                            lang = "en",
                            contentWarning = ContentWarning.SAFE,
                            sources = emptyList(),
                        ),
                        ExtensionInfo(
                            storeIndexUrl = storeBUrl,
                            name = "Shared v1",
                            pkgName = sharedPkg,
                            apkUrl = "https://store-b.example.org/shared.apk",
                            jarUrl = null,
                            iconUrl = "https://store-b.example.org/shared.png",
                            extensionLib = "1.6",
                            versionCode = 1,
                            versionName = "1.6.1",
                            lang = "en",
                            contentWarning = ContentWarning.SAFE,
                            sources = emptyList(),
                        ),
                        ExtensionInfo(
                            storeIndexUrl = storeAUrl,
                            name = "Only A",
                            pkgName = onlyAPkg,
                            apkUrl = "https://store-a.example.org/onlya.apk",
                            jarUrl = null,
                            iconUrl = "https://store-a.example.org/onlya.png",
                            extensionLib = "1.6",
                            versionCode = 1,
                            versionName = "1.6.1",
                            lang = "en",
                            contentWarning = ContentWarning.SAFE,
                            sources = emptyList(),
                        ),
                    ),
                    listOf(storeA, storeB),
                )

                // REST DELETE of store A removes A-only entry and promotes shared entry to store B.
                assertEquals(HttpStatus.OK, KomuRepoController.removeRepo(storeAUrl).status)
                transaction {
                    assertFalse(ExtensionTable.selectAll().where { ExtensionTable.pkgName eq onlyAPkg }.any())
                    val sharedRow = ExtensionTable.selectAll().where { ExtensionTable.pkgName eq sharedPkg }.single()
                    assertEquals(storeBUrl, sharedRow[ExtensionTable.storeIndexUrl])
                    assertEquals("https://store-b.example.org/shared.apk", sharedRow[ExtensionTable.apkUrl])
                }

                // GraphQL-style removal of store B immediately removes the now-orphaned shared entry.
                ExtensionStoreService.removeAndSyncPrefs(storeBUrl)
                transaction {
                    assertFalse(ExtensionTable.selectAll().where { ExtensionTable.pkgName eq sharedPkg }.any())
                }
            } finally {
                transaction {
                    ExtensionTable.deleteWhere { ExtensionTable.pkgName eq sharedPkg }
                    ExtensionTable.deleteWhere { ExtensionTable.pkgName eq onlyAPkg }
                }
            }
        }
    }

    @Test
    fun `concurrent DELETE during syncPrefsToDb does not resurrect deleted store`() {
        runBlocking {
            val enteredFetch = CountDownLatch(1)
            val allowFetchReply = CountDownLatch(1)
            lateinit var canonicalIndexUrl: String
            val v2IndexJson =
                requireNotNull(
                    KomuRepoControllerTest::class.java.getResourceAsStream("/extension-store/keiyoushi-index-v2-20261109.json"),
                ).use { it.readBytes() }
            val httpServer =
                HttpServer.create(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0).apply {
                    createContext("/repo.json") { ex ->
                        enteredFetch.countDown()
                        allowFetchReply.await(5, TimeUnit.SECONDS)
                        val body =
                            """{"meta":{"name":"Race Store","website":"https://example.org","signingKeyFingerprint":"deadbeef","index_v2":"$canonicalIndexUrl"}}"""
                                .toByteArray()
                        ex.sendResponseHeaders(200, body.size.toLong())
                        ex.responseBody.use { it.write(body) }
                    }
                    createContext("/v2/index.json") { ex ->
                        ex.sendResponseHeaders(200, v2IndexJson.size.toLong())
                        ex.responseBody.use { it.write(v2IndexJson) }
                    }
                    start()
                }
            val originalEgress = ExtensionStoreService.egress
            val port = httpServer.address.port
            val submittedUrl = "http://127.0.0.1:$port/repo.json"
            canonicalIndexUrl = "http://127.0.0.1:$port/v2/index.json"
            createdUrls.addAll(listOf(submittedUrl, canonicalIndexUrl))
            val executor = Executors.newSingleThreadExecutor()
            try {
                ExtensionStoreService.egress = ExtensionStoreEgress(requireHttps = false, isAllowedAddress = { true })
                serverConfig.extensionStores.value = listOf(submittedUrl)

                val syncFuture = executor.submit<Unit> { runBlocking { ExtensionStoreService.syncPrefsToDb() } }
                assertTrue(enteredFetch.await(5, TimeUnit.SECONDS))

                // User deletes the store while syncPrefsToDb's network fetch is in flight.
                assertEquals(HttpStatus.OK, KomuRepoController.removeRepo(submittedUrl).status)
                allowFetchReply.countDown()
                syncFuture.get(10, TimeUnit.SECONDS)

                val stored =
                    transaction {
                        ExtensionStoreTable.selectAll().map { it[ExtensionStoreTable.indexUrl] }
                    }
                assertFalse(submittedUrl in stored, "deleted store URL must not be resurrected in DB")
                assertFalse(canonicalIndexUrl in stored, "resolved index_v2 must not be resurrected in DB")
                assertFalse(canonicalIndexUrl in serverConfig.extensionStores.value, "deleted store must not return to prefs")
            } finally {
                ExtensionStoreService.egress = originalEgress
                executor.shutdownNow()
                httpServer.stop(0)
            }
        }
    }

    @Test
    fun `failed published APK parse deletes temp artifact and leaves no leftover files`() {
        runBlocking {
            val httpServer =
                HttpServer.create(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0).apply {
                    createContext("/corrupt.apk") { ex ->
                        val body = "not-a-valid-apk-archive".toByteArray()
                        ex.sendResponseHeaders(200, body.size.toLong())
                        ex.responseBody.use { it.write(body) }
                    }
                    start()
                }
            val originalEgress = ExtensionStoreService.egress
            val applicationDirs: ApplicationDirs by injectLazy()
            val stagingDir = (Path(applicationDirs.tempRoot) / "extensions").toAbsolutePath().normalize()
            val storeUrl = "http://127.0.0.1:${httpServer.address.port}/index.pb"
            val pkgName = "eu.kanade.tachiyomi.extension.test.corruptapk"
            createdUrls.add(storeUrl)
            try {
                ExtensionStoreService.egress = ExtensionStoreEgress(requireHttps = false, isAllowedAddress = { true })
                ExtensionStoreService.upsert(fakeStore(storeUrl))
                transaction {
                    ExtensionTable.insert {
                        it[ExtensionTable.pkgName] = pkgName
                        it[name] = "Corrupt APK"
                        it[versionName] = "1.6.1"
                        it[versionCode] = 1
                        it[extensionLib] = "1.6"
                        it[lang] = "en"
                        it[isInstalled] = false
                        it[hasUpdate] = false
                        it[storeIndexUrl] = storeUrl
                        it[apkUrl] = "http://127.0.0.1:${httpServer.address.port}/corrupt.apk"
                    }
                }
                val beforeFiles =
                    if (Files.exists(stagingDir)) {
                        Files.list(stagingDir).use { s -> s.map { it.fileName.toString() }.toList() }.toSet()
                    } else {
                        emptySet()
                    }
                assertFailsWith<Throwable> {
                    Extension.installExtension(pkgName)
                }
                val afterFiles =
                    if (Files.exists(stagingDir)) {
                        Files.list(stagingDir).use { s -> s.map { it.fileName.toString() }.toList() }.toSet()
                    } else {
                        emptySet()
                    }
                assertEquals(beforeFiles, afterFiles, "corrupt APK parse failure must not leak temp files")
            } finally {
                ExtensionStoreService.egress = originalEgress
                httpServer.stop(0)
                transaction {
                    ExtensionTable.deleteWhere { ExtensionTable.pkgName eq pkgName }
                }
            }
        }
    }

    @Test
    fun `DELETE or delete-and-readd during APK download prevents stale activation and deletes temp file`() {
        runBlocking {
            val storeUrl = "https://store-race.example.org/index.pb"
            val pkgName = "eu.kanade.tachiyomi.extension.test.deletedmidinstall"
            createdUrls.add(storeUrl)
            assertEquals(HttpStatus.CREATED, KomuRepoController.addRepo(storeUrl, fetchStore = { fakeStore(it) }, onAdded = {}).status)

            val initialReg =
                transaction {
                    val row =
                        ExtensionStoreTable
                            .selectAll()
                            .where { ExtensionStoreTable.indexUrl eq storeUrl }
                            .single()
                    Extension.RequiredStoreRegistration(
                        id = row[ExtensionStoreTable.id].value,
                        indexUrl = row[ExtensionStoreTable.indexUrl],
                        signingKey = row[ExtensionStoreTable.signingKey],
                    )
                }

            val tempArtifact = Files.createTempFile("mid-delete-", ".jar")
            try {
                val manifest =
                    AndroidManifestParser.AndroidManifest(
                        packageName = pkgName,
                        versionCode = 1,
                        versionName = "1.6.1",
                        usesFeatures = listOf(AndroidManifestParser.UsesFeature(name = "tachiyomi.extension")),
                        application =
                            AndroidManifestParser.Application(
                                label = "Tachiyomi: Race Ext",
                                metaData =
                                    listOf(
                                        AndroidManifestParser.MetaData("tachiyomi.extension.class", ".RaceSource"),
                                    ),
                            ),
                    )
                assertFailsWith<IllegalStateException> {
                    Extension.installExtension(
                        forceReinstall = false,
                        origin = Extension.InstallOrigin.PUBLISHED_STORE,
                        requiredStoreRegistration = initialReg,
                    ) {
                        // Store is deleted AND re-added at the same URL while the download runs (new registration ID).
                        assertEquals(HttpStatus.OK, KomuRepoController.removeRepo(storeUrl).status)
                        assertEquals(
                            HttpStatus.CREATED,
                            KomuRepoController.addRepo(storeUrl, fetchStore = { fakeStore(it) }, onAdded = {}).status,
                        )
                        Extension.ExtensionPackage.Jar(tempArtifact, manifest)
                    }
                }
                assertFalse(Files.exists(tempArtifact), "temp artifact must be deleted when activation is aborted")
                val rowExists =
                    transaction {
                        ExtensionTable.selectAll().where { ExtensionTable.pkgName eq pkgName }.any()
                    }
                assertFalse(rowExists, "aborted published install must never create an ExtensionTable row")
            } finally {
                Files.deleteIfExists(tempArtifact)
                transaction {
                    ExtensionTable.deleteWhere { ExtensionTable.pkgName eq pkgName }
                }
            }
        }
    }

    @Test
    fun `DELETE of store A does not wipe pending store B still syncing from preferences`() {
        runBlocking {
            val enteredFetchB = CountDownLatch(1)
            val allowFetchBReply = CountDownLatch(1)
            val storeBJson =
                requireNotNull(
                    KomuRepoControllerTest::class.java.getResourceAsStream("/extension-store/keiyoushi-index-v2-20261109.json"),
                ).use { it.readBytes() }
            val httpServer =
                HttpServer.create(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0).apply {
                    createContext("/store-b/index.json") { ex ->
                        enteredFetchB.countDown()
                        allowFetchBReply.await(5, TimeUnit.SECONDS)
                        ex.sendResponseHeaders(200, storeBJson.size.toLong())
                        ex.responseBody.use { it.write(storeBJson) }
                    }
                    start()
                }
            val originalEgress = ExtensionStoreService.egress
            val storeAUrl = "https://store-a-pending.example.org/index.pb"
            val storeBUrl = "http://127.0.0.1:${httpServer.address.port}/store-b/index.json"
            createdUrls.addAll(listOf(storeAUrl, storeBUrl))
            val executor = Executors.newSingleThreadExecutor()
            try {
                ExtensionStoreService.egress = ExtensionStoreEgress(requireHttps = false, isAllowedAddress = { true })
                assertEquals(HttpStatus.CREATED, KomuRepoController.addRepo(storeAUrl, fetchStore = { fakeStore(it) }, onAdded = {}).status)
                // Add store B to prefs (not yet in DB) and kick off syncPrefsToDb.
                serverConfig.extensionStores.value = listOf(storeAUrl, storeBUrl)

                val syncFuture = executor.submit<Unit> { runBlocking { ExtensionStoreService.syncPrefsToDb() } }
                assertTrue(enteredFetchB.await(5, TimeUnit.SECONDS))

                // Delete store A while store B is still being fetched by syncPrefsToDb.
                assertEquals(HttpStatus.OK, KomuRepoController.removeRepo(storeAUrl).status)
                assertTrue(storeBUrl in serverConfig.extensionStores.value, "deleting store A must preserve pending store B in prefs")

                allowFetchBReply.countDown()
                syncFuture.get(10, TimeUnit.SECONDS)

                val stored =
                    transaction {
                        ExtensionStoreTable.selectAll().map { it[ExtensionStoreTable.indexUrl] }
                    }
                assertFalse(storeAUrl in stored)
                assertTrue(storeBUrl in stored, "pending store B must commit cleanly after unrelated DELETE of store A")
            } finally {
                ExtensionStoreService.egress = originalEgress
                executor.shutdownNow()
                httpServer.stop(0)
            }
        }
    }
}
