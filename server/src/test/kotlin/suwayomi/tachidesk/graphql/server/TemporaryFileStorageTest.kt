package suwayomi.tachidesk.graphql.server

import java.io.ByteArrayInputStream
import kotlin.io.path.readBytes
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

class TemporaryFileStorageTest {
    @Test
    fun `saves under an opaque token with extension and restores original filename`() {
        val payload = "backup-bytes".toByteArray()
        val token = TemporaryFileStorage.saveFile("komu-2026-12-13.tachibk", ByteArrayInputStream(payload))

        assertTrue(token.endsWith(".tachibk"), "expected .tachibk suffix in $token")
        assertNotEquals("komu-2026-12-13.tachibk", token)
        assertTrue(Regex("^[A-Za-z0-9_-]+\\.tachibk$").matches(token), "token must be URL-safe: $token")

        val stored = TemporaryFileStorage.retrieveFile(token)
        assertEquals("komu-2026-12-13.tachibk", stored.filename)
        assertContentEquals(payload, stored.path.readBytes())
    }

    @Test
    fun `rejects unknown tokens and path traversal attempts`() {
        assertFailsWith<IllegalStateException> {
            TemporaryFileStorage.retrieveFile("../etc/passwd")
        }
        assertFailsWith<IllegalStateException> {
            TemporaryFileStorage.retrieveFile("missing-token.tachibk")
        }
    }

    @Test
    fun `cleans up partial file when input stream fails mid-write`() {
        val probeToken = TemporaryFileStorage.saveFile("probe.tachibk", ByteArrayInputStream("ok".toByteArray()))
        val folder = TemporaryFileStorage.retrieveFile(probeToken).path.parent
        val beforeCount = java.nio.file.Files.list(folder).use { it.count() }

        val failingStream =
            object : java.io.InputStream() {
                private var calls = 0

                override fun read(): Int {
                    if (calls++ < 4) return 'x'.code
                    throw java.io.IOException("simulated export interruption")
                }
            }
        assertFailsWith<java.io.IOException> {
            TemporaryFileStorage.saveFile("broken.tachibk", failingStream)
        }
        val afterCount = java.nio.file.Files.list(folder).use { it.count() }
        assertEquals(beforeCount, afterCount, "failed saveFile must not leave a partial file behind")
    }
}
