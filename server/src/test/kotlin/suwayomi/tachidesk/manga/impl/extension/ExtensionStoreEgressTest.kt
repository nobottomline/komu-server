package suwayomi.tachidesk.manga.impl.extension

import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.runBlocking
import okhttp3.OkHttpClient
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.net.InetAddress
import java.net.InetSocketAddress
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ExtensionStoreEgressTest {
    private val server: HttpServer =
        HttpServer.create(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0).apply {
            createContext("/ok") { ex ->
                val body = "ok".toByteArray()
                ex.sendResponseHeaders(200, body.size.toLong())
                ex.responseBody.use { it.write(body) }
            }
            createContext("/redirect-ok") { ex ->
                ex.responseHeaders.add("Location", "/ok")
                ex.sendResponseHeaders(302, -1)
                ex.close()
            }
            createContext("/redirect-loop-a") { ex ->
                ex.responseHeaders.add("Location", "/redirect-loop-b")
                ex.sendResponseHeaders(302, -1)
                ex.close()
            }
            createContext("/redirect-loop-b") { ex ->
                ex.responseHeaders.add("Location", "/redirect-loop-a")
                ex.sendResponseHeaders(302, -1)
                ex.close()
            }
            createContext("/redirect-private") { ex ->
                ex.responseHeaders.add("Location", "https://127.0.0.1/secret")
                ex.sendResponseHeaders(302, -1)
                ex.close()
            }
            createContext("/too-big") { ex ->
                val body = ByteArray(256) { 1 }
                ex.sendResponseHeaders(200, body.size.toLong())
                ex.responseBody.use { it.write(body) }
            }
            start()
        }

    private fun base() = "http://127.0.0.1:${server.address.port}"

    @AfterAll
    fun stop() = server.stop(0)

    @Test
    fun `accepts valid https store URLs across github raw and third-party hosts`() {
        val egress = ExtensionStoreEgress.default()
        val valid =
            listOf(
                "https://github.com/keiyoushi/extensions/raw/repo/index.pb",
                "https://github.com/keiyoushi/extensions/raw/repo/repo.json",
                "https://raw.githubusercontent.com/keiyoushi/extensions/repo/index.pb",
                "https://raw.githubusercontent.com/keiyoushi/extensions/repo/index.json",
                "https://raw.githubusercontent.com/keiyoushi/extensions/repo/index.min.json",
                "https://keiyoushi.github.io/extensions/repo.json",
                "https://codeberg.org/example/extensions/raw/branch/main/index.pb",
            )
        for (url in valid) {
            assertEquals(url, egress.validateSubmittedStoreUrl(url).toString())
        }
    }

    @Test
    fun `rejects non-https, file, userinfo, query, fragment, local hosts, private IPs and bad suffixes`() {
        val egress = ExtensionStoreEgress.default()
        val invalid =
            listOf(
                "http://github.com/keiyoushi/extensions/raw/repo/index.pb",
                "file:///tmp/index.pb",
                "https://user:pass@github.com/keiyoushi/extensions/raw/repo/index.pb",
                "https://github.com/keiyoushi/extensions/raw/repo/index.pb?token=1",
                "https://github.com/keiyoushi/extensions/raw/repo/index.pb#frag",
                "https://localhost/repo/index.pb",
                "https://foo.local/repo/index.pb",
                "https://127.0.0.1/repo/index.pb",
                "https://10.0.0.1/repo/index.pb",
                "https://169.254.169.254/latest/repo.json",
                "https://[::1]/repo/index.pb",
                "https://github.com/keiyoushi/extensions/raw/repo/not-a-store.txt",
                "https://github.com/keiyoushi/extensions/raw/repo/",
            )
        for (url in invalid) {
            assertFailsWith<ExtensionStoreEgressRefused>("expected refusal for $url") {
                egress.validateSubmittedStoreUrl(url)
            }
        }
    }

    @Test
    fun `default egress blocks loopback before connecting`() =
        runBlocking {
            val egress = ExtensionStoreEgress.default()
            assertFailsWith<ExtensionStoreEgressRefused> {
                egress.getBytes(OkHttpClient(), "${base()}/ok")
            }
        }

    @Test
    fun `enforces redirect cycle detection, hop policy and maximum payload size`() =
        runBlocking {
            val client = OkHttpClient()
            val permissive = ExtensionStoreEgress(requireHttps = false, isAllowedAddress = { true }, maximumBytes = 64)
            assertEquals("ok", permissive.getBytes(client, "${base()}/redirect-ok").decodeToString())

            assertFailsWith<ExtensionStoreEgressRefused> {
                permissive.getBytes(client, "${base()}/redirect-loop-a")
            }
            assertFailsWith<ExtensionStoreEgressRefused> {
                permissive.getBytes(client, "${base()}/too-big")
            }

            // Redirect to loopback is blocked when only non-loopback is allowed on the target hop.
            var hop = 0
            val blockSecondHop =
                ExtensionStoreEgress(
                    requireHttps = false,
                    isAllowedAddress = {
                        hop++
                        hop <= 2 // allow first hop DNS + peer, refuse redirect hop
                    },
                )
            assertFailsWith<ExtensionStoreEgressRefused> {
                blockSecondHop.getBytes(client, "${base()}/redirect-private")
            }
        }

    @Test
    fun `sibling url rewriting preserves path case and segments`() {
        assertEquals(
            "https://example.org/MyRepo/Main/repo.json",
            ExtensionStoreEgress.siblingRepoJsonUrl("https://example.org/MyRepo/Main/index.min.json"),
        )
        assertEquals(
            "https://example.org/MyRepo/Main/index.min.json",
            ExtensionStoreEgress.siblingLegacyIndexUrl("https://example.org/MyRepo/Main/repo.json"),
        )
    }
}
