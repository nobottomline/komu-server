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
}
