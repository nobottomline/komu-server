package suwayomi.tachidesk.server

import io.javalin.http.Context
import io.javalin.rendering.FileRenderer
import io.mockk.mockk
import org.jetbrains.exposed.v1.core.DatabaseConfig
import org.jetbrains.exposed.v1.core.ExperimentalKeywordApi
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.transactions.TransactionManager
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import suwayomi.tachidesk.i18n.LocalizationHelper
import suwayomi.tachidesk.server.database.databaseUp
import suwayomi.tachidesk.test.ApplicationTest
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class StartupBootstrapOptimizationTest : ApplicationTest() {
    @Test
    fun `shouldSkipEagerWebUISetup skips only on iOS when WebUI is disabled`() {
        assertTrue(JavalinSetup.shouldSkipEagerWebUISetup(isIOS = true, webUIEnabled = false))
        assertFalse(JavalinSetup.shouldSkipEagerWebUISetup(isIOS = true, webUIEnabled = true))
        assertFalse(JavalinSetup.shouldSkipEagerWebUISetup(isIOS = false, webUIEnabled = false))
        assertFalse(JavalinSetup.shouldSkipEagerWebUISetup(isIOS = false, webUIEnabled = true))
    }

    @Test
    fun `LazyJteFileRenderer defers delegate creation until first render`() {
        val creations = AtomicInteger(0)
        val renderer =
            JavalinSetup.LazyJteFileRenderer {
                creations.incrementAndGet()
                FileRenderer { filePath, _, _ -> "rendered:$filePath" }
            }
        assertEquals(0, creations.get())

        val ctx = mockk<Context>(relaxed = true)
        assertEquals("rendered:Login.jte", renderer.render("Login.jte", emptyMap(), ctx))
        assertEquals("rendered:Webview.jte", renderer.render("Webview.jte", emptyMap(), ctx))
        assertEquals(1, creations.get())
    }

    @Test
    fun `StartupPhaseTimer formats all startup phases in order without sensitive data`() {
        val clock = AtomicLong(1_000_000_000L)
        val timer = StartupPhaseTimer { clock.get() }
        val durationsMs =
            listOf(
                "config" to 12L,
                "koin" to 34L,
                "androidCompat" to 56L,
                "conf" to 7L,
                "db" to 89L,
                "localSource" to 3L,
                "checkpoint" to 15L,
                "javalin" to 42L,
            )
        durationsMs.forEach { (phase, ms) ->
            timer.measure(phase) {
                clock.addAndGet(ms * 1_000_000L)
            }
        }
        assertEquals(
            "Startup phases (ms): config=12 koin=34 androidCompat=56 conf=7 db=89 localSource=3 checkpoint=15 javalin=42 total=258",
            timer.formatSummary(),
        )
    }

    @Test
    fun `LocalizationHelper initialize stays lazy and loads locales on demand`() {
        LocalizationHelper.initialize()
        val locales = LocalizationHelper.getSupportedLocales()
        assertTrue(locales.isNotEmpty())
        assertTrue(LocalizationHelper.isLoaded)
    }

    @Test
    fun `databaseUp reports mutation on fresh database and no mutation on steady-state reopen`(
        @TempDir tempDir: Path,
    ) {
        val previousDefaultDatabase = TransactionManager.defaultDatabase
        val dbUrl = "jdbc:h2:${tempDir.resolve("startup-check").toAbsolutePath()}"
        val dbConfig =
            DatabaseConfig {
                useNestedTransactions = true
                @OptIn(ExperimentalKeywordApi::class)
                preserveKeywordCasing = false
            }
        var freshDb: Database? = null
        var reopenDb: Database? = null
        try {
            freshDb = Database.connect(dbUrl, "org.h2.Driver", databaseConfig = dbConfig)
            val firstMutated = databaseUp(freshDb)
            assertTrue(firstMutated, "fresh database must report mutation so CHECKPOINT SYNC runs")

            reopenDb = Database.connect(dbUrl, "org.h2.Driver", databaseConfig = dbConfig)
            val secondMutated = databaseUp(reopenDb)
            assertFalse(secondMutated, "already-migrated database with zero pending migrations must report no mutation")
        } finally {
            reopenDb?.let { TransactionManager.closeAndUnregister(it) }
            freshDb?.let { TransactionManager.closeAndUnregister(it) }
            TransactionManager.defaultDatabase = previousDefaultDatabase
        }
    }
}
