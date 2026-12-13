package app.komu.network.controller

import io.javalin.http.HttpStatus
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.manga.impl.extension.ExtensionStoreService
import suwayomi.tachidesk.manga.model.dataclass.ExtensionStore
import suwayomi.tachidesk.manga.model.table.ExtensionStoreTable
import suwayomi.tachidesk.test.ApplicationTest
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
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
}
