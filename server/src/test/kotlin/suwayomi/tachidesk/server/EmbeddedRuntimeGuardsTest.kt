package suwayomi.tachidesk.server

import android.webkit.WebView
import io.mockk.mockk
import org.junit.jupiter.api.Test
import xyz.nulldev.androidcompat.webkit.WebViewProviders
import xyz.nulldev.androidcompat.webkit.WebViewUnavailableException
import xyz.nulldev.ts.config.resolveApplicationRootDir
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class EmbeddedRuntimeGuardsTest {
    @Test
    fun `EmbeddedRuntimePlatform disables desktop features on iOS or when runtime jars are omitted`() {
        assertFalse(EmbeddedRuntimePlatform.supportsCEF(platform = "ios", cefPresent = true))
        assertFalse(EmbeddedRuntimePlatform.supportsCEF(platform = null, cefPresent = false))
        assertTrue(EmbeddedRuntimePlatform.supportsCEF(platform = null, cefPresent = true))

        assertFalse(EmbeddedRuntimePlatform.supportsSystemTray(platform = "ios", trayPresent = true))
        assertFalse(EmbeddedRuntimePlatform.supportsSystemTray(platform = null, trayPresent = false))
        assertTrue(EmbeddedRuntimePlatform.supportsSystemTray(platform = null, trayPresent = true))

        assertFalse(EmbeddedRuntimePlatform.supportsPostgreSQL(platform = "ios", driverPresent = true))
        assertFalse(EmbeddedRuntimePlatform.supportsPostgreSQL(platform = null, driverPresent = false))
        assertTrue(EmbeddedRuntimePlatform.supportsPostgreSQL(platform = null, driverPresent = true))
    }

    @Test
    fun `WebViewProviders fails fast with typed exception when KCEF is omitted on desktop`() {
        val factory = WebViewProviders.factoryFor(platform = null, kcefAvailable = false)
        val view = mockk<WebView>(relaxed = true)
        assertFailsWith<WebViewUnavailableException> {
            factory.call(view)
        }
    }

    @Test
    fun `resolveApplicationRootDir skips AppDirs fallback when rootDir is configured`() {
        val fallbackCalls = AtomicInteger(0)
        val resolved =
            resolveApplicationRootDir(configuredRootDir = "/var/mobile/komu-data") {
                fallbackCalls.incrementAndGet()
                "/should/not/be/called"
            }
        assertEquals("/var/mobile/komu-data", resolved)
        assertEquals(0, fallbackCalls.get())

        val fallbackResolved =
            resolveApplicationRootDir(configuredRootDir = null) {
                fallbackCalls.incrementAndGet()
                "/desktop/default"
            }
        assertEquals("/desktop/default", fallbackResolved)
        assertEquals(1, fallbackCalls.get())
    }
}
