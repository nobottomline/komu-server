package suwayomi.tachidesk.manga.impl.extension

import com.sun.net.httpserver.HttpServer
import eu.kanade.tachiyomi.network.interceptor.CloudflareInterceptor
import eu.kanade.tachiyomi.network.interceptor.UserAgentInterceptor
import kotlinx.coroutines.runBlocking
import okhttp3.Cookie
import okhttp3.CookieJar
import okhttp3.HttpUrl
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
            createContext("/echo-headers") { ex ->
                val cookie = ex.requestHeaders.getFirst("Cookie").orEmpty()
                val ua = ex.requestHeaders.getFirst("User-Agent").orEmpty()
                val body = "cookie=$cookie|ua=$ua".toByteArray()
                ex.sendResponseHeaders(200, body.size.toLong())
                ex.responseBody.use { it.write(body) }
            }
            createContext("/cf-challenge") { ex ->
                ex.responseHeaders.add("Server", "cloudflare")
                val body = "challenge".toByteArray()
                ex.sendResponseHeaders(403, body.size.toLong())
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
    fun `default egress blocks loopback before connecting`() {
        runBlocking {
            val egress = ExtensionStoreEgress.default()
            assertFailsWith<ExtensionStoreEgressRefused> {
                egress.getBytes(OkHttpClient(), "${base()}/ok")
            }
        }
    }

    @Test
    fun `enforces redirect cycle detection, hop policy and maximum payload size`() {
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
    }

    @Test
    fun `sibling url rewriting preserves path case and segments and handles uppercase REPO JSON`() {
        assertEquals(
            "https://example.org/MyRepo/Main/repo.json",
            ExtensionStoreEgress.siblingRepoJsonUrl("https://example.org/MyRepo/Main/index.min.json"),
        )
        assertEquals(
            "https://example.org/MyRepo/Main/index.min.json",
            ExtensionStoreEgress.siblingLegacyIndexUrl("https://example.org/MyRepo/Main/repo.json"),
        )
        assertEquals(
            "https://example.org/MyRepo/Main/index.min.json",
            ExtensionStoreEgress.siblingLegacyIndexUrl("https://example.org/MyRepo/Main/REPO.JSON"),
        )
        assertEquals(
            "https://example.org/MyRepo/Main",
            ExtensionStoreEgress.legacyStoreBaseUrl("https://example.org/MyRepo/Main/REPO.JSON"),
        )
        assertEquals(
            "https://example.org",
            ExtensionStoreEgress.legacyStoreBaseUrl("https://example.org/REPO.JSON"),
        )
    }

    @Test
    fun `normalizes github aliases with nested subdirectories and redacts sensitive log fields`() {
        val subRaw = "https://github.com/Org/Repo/raw/main/catalogue/v2/index.pb"
        val subRefs = "https://github.com/Org/Repo/raw/refs/heads/main/catalogue/v2/index.pb"
        val subRawUser = "https://raw.githubusercontent.com/org/repo/main/catalogue/v2/index.pb"
        assertEquals(subRawUser, ExtensionStoreEgress.canonicalKey(subRaw))
        assertEquals(subRawUser, ExtensionStoreEgress.canonicalKey(subRefs))
        assertEquals(subRawUser, ExtensionStoreEgress.canonicalKey(subRawUser))

        assertEquals(
            "https://example.org",
            ExtensionStoreEgress.sanitizedHostForLog("https://user:secret@example.org/private/index.pb?token=abc#frag"),
        )
    }

    @Test
    fun `dedicated client never invokes caller application interceptors and enforces bounds on icon and apk downloads`() =
        runBlocking {
            var callerInterceptorInvoked = false
            val referenceClient =
                OkHttpClient
                    .Builder()
                    .addInterceptor { chain ->
                        callerInterceptorInvoked = true
                        chain.proceed(chain.request())
                    }.build()
            val permissive = ExtensionStoreEgress(requireHttps = false, isAllowedAddress = { true }, maximumBytes = 64)

            assertEquals("ok", permissive.getBytes(referenceClient, "${base()}/ok").decodeToString())
            assertEquals(false, callerInterceptorInvoked, "egress must use a dedicated client without caller interceptors")

            permissive.getBoundedResponse(referenceClient, "${base()}/ok", maxBytes = 64).use { resp ->
                assertEquals(200, resp.code)
                assertEquals("ok", resp.body.string())
            }
            assertFailsWith<ExtensionStoreEgressRefused> {
                permissive.getBoundedResponse(referenceClient, "${base()}/too-big", maxBytes = 64)
            }

            val dest = java.nio.file.Files.createTempFile("egress-apk-", ".apk")
            val existing = java.nio.file.Files.createTempFile("egress-existing-", ".apk")
            java.nio.file.Files.writeString(existing, "keep-me")
            val oversizeDest = dest.resolveSibling("egress-oversize-${System.nanoTime()}.apk")
            try {
                permissive.downloadToFile(referenceClient, "${base()}/ok", dest, maxBytes = 64)
                assertEquals("ok", java.nio.file.Files.readString(dest))
                assertFailsWith<ExtensionStoreEgressRefused> {
                    permissive.downloadToFile(referenceClient, "${base()}/too-big", oversizeDest, maxBytes = 64)
                }
                assertEquals(false, java.nio.file.Files.exists(oversizeDest), "oversized artifact must not be left behind")
                // Failed download targeting an existing path must never delete the caller's pre-existing file.
                assertFailsWith<ExtensionStoreEgressRefused> {
                    permissive.downloadToFile(referenceClient, "${base()}/too-big", existing, maxBytes = 64)
                }
                assertEquals("keep-me", java.nio.file.Files.readString(existing))
            } finally {
                java.nio.file.Files.deleteIfExists(dest)
                java.nio.file.Files.deleteIfExists(existing)
                java.nio.file.Files.deleteIfExists(oversizeDest)
            }
        }

    @Test
    fun `blocks numeric IPv4 loopback encoding before opening a TCP connection`() =
        runBlocking {
            val accepted = java.util.concurrent.atomic.AtomicInteger(0)
            java.net.ServerSocket(0, 5, InetAddress.getByName("127.0.0.1")).use { listener ->
                listener.soTimeout = 1_500
                val acceptor =
                    kotlin.concurrent.thread(isDaemon = true) {
                        runCatching {
                            listener.accept().use { accepted.incrementAndGet() }
                        }
                    }
                // 2130706433 == 127.0.0.1; requireHttps = false exercises socket connect guard on HTTP
                val publicOnlyHttp = ExtensionStoreEgress(requireHttps = false)
                assertFailsWith<ExtensionStoreEgressRefused> {
                    publicOnlyHttp.getBytes(OkHttpClient(), "http://2130706433:${listener.localPort}/ok")
                }
                listener.close()
                acceptor.join(2_000)
                assertEquals(0, accepted.get(), "refused numeric IPv4 must never receive a TCP connection")
            }
        }

    @Test
    fun `preserves cookie jar and user agent while never delegating to CloudflareInterceptor`() {
        runBlocking {
            val jar =
                object : CookieJar {
                    override fun saveFromResponse(
                        url: HttpUrl,
                        cookies: List<Cookie>,
                    ) = Unit

                    override fun loadForRequest(url: HttpUrl): List<Cookie> =
                        listOf(
                            Cookie
                                .Builder()
                                .name("cf_clearance")
                                .value("token-123")
                                .domain(url.host)
                                .build(),
                        )
                }
            val referenceClient =
                OkHttpClient
                    .Builder()
                    .cookieJar(jar)
                    .addInterceptor(UserAgentInterceptor { "KomuTestUA/1.0" })
                    .addInterceptor(CloudflareInterceptor(setUserAgent = {}))
                    .build()
            val permissive = ExtensionStoreEgress(requireHttps = false, isAllowedAddress = { true }, maximumBytes = 256)
            val echoed = permissive.getBytes(referenceClient, "${base()}/echo-headers").decodeToString()
            assertEquals("cookie=cf_clearance=token-123|ua=KomuTestUA/1.0", echoed)

            // Cloudflare 403 must surface as HTTP error 403 directly, never delegating to FlareSolverr.
            val err =
                assertFailsWith<java.io.IOException> {
                    permissive.getBytes(referenceClient, "${base()}/cf-challenge")
                }
            assertEquals("HTTP error 403", err.message)

            // Sanitized error summary must never echo raw decoder payload URLs.
            val fakeDecoderError = IllegalArgumentException("Unexpected JSON at https://secret.example/path?token=123")
            assertEquals("IllegalArgumentException", ExtensionStoreEgress.sanitizedErrorSummary(fakeDecoderError))
        }
    }
}
