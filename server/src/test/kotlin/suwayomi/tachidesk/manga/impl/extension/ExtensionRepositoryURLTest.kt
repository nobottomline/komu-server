package suwayomi.tachidesk.manga.impl.extension

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ExtensionRepositoryURLTest {
    @Test
    fun `canonical protobuf and descriptors are accepted without breaking migration capture groups`() {
        for (file in listOf("index.pb", "repo.json", "index.min.json", "index.json")) {
            val rawGithubUser = "https://raw.githubusercontent.com/keiyoushi/extensions/repo/$file"
            val rawGithub = "https://github.com/keiyoushi/extensions/raw/repo/$file"
            val rawRefsHeads = "https://github.com/keiyoushi/extensions/raw/refs/heads/repo/$file"
            val treeGithub = "https://github.com/keiyoushi/extensions/tree/repo/$file"
            val blobGithub = "https://github.com/keiyoushi/extensions/blob/repo/$file"

            for (url in listOf(rawGithubUser, rawGithub, rawRefsHeads, treeGithub, blobGithub)) {
                val match = requireNotNull(repoMatchRegex.matchEntire(url)) { "expected match for $url" }
                assertEquals("keiyoushi", match.groupValues[2], url)
                assertEquals("extensions", match.groupValues[3], url)
                assertEquals("repo", match.groupValues[4], url)
                assertEquals(file, match.groupValues[5], url)
            }
        }
    }

    @Test
    fun `protobuf support does not widen the legacy github regex host and scheme policy`() {
        for (url in listOf(
            "http://raw.githubusercontent.com/keiyoushi/extensions/repo/index.pb",
            "https://example.com/keiyoushi/extensions/repo/index.pb",
            "https://github.com.evil.example/keiyoushi/extensions/repo/index.pb",
            "file:///tmp/index.pb",
        )) {
            assertFalse(url.matches(repoMatchRegex), url)
        }
    }

    @Test
    fun `canonical key normalizes github raw and raw-githubusercontent aliases locally`() {
        val raw = "https://github.com/keiyoushi/extensions/raw/repo/index.pb"
        val rawRefs = "https://github.com/keiyoushi/extensions/raw/refs/heads/repo/index.pb"
        val rawUser = "https://raw.githubusercontent.com/keiyoushi/extensions/repo/index.pb"
        val expected = "https://raw.githubusercontent.com/keiyoushi/extensions/repo/index.pb"

        assertEquals(expected, ExtensionStoreEgress.canonicalKey(raw))
        assertEquals(expected, ExtensionStoreEgress.canonicalKey(rawRefs))
        assertEquals(expected, ExtensionStoreEgress.canonicalKey(rawUser))
        val thirdParty = ExtensionStoreEgress.canonicalKey("https://keiyoushi.github.io/extensions/repo.json")
        assertTrue(thirdParty.startsWith("https://keiyoushi.github.io/"))
    }
}
