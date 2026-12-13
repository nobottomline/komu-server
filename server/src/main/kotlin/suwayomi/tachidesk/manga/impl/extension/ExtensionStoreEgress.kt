/*
 * Copyright (C) Contributors to the Komu project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */
package suwayomi.tachidesk.manga.impl.extension

import app.komu.covers.CoverEgress
import eu.kanade.tachiyomi.network.GET
import eu.kanade.tachiyomi.network.interceptor.UserAgentInterceptor
import kotlinx.coroutines.suspendCancellableCoroutine
import okhttp3.CacheControl
import okhttp3.Call
import okhttp3.Callback
import okhttp3.Dns
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.Interceptor
import okhttp3.MediaType.Companion.toMediaTypeOrNull
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import java.io.IOException
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Proxy
import java.net.Socket
import java.net.SocketAddress
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.util.concurrent.TimeUnit
import javax.net.SocketFactory
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.io.path.createDirectories
import kotlin.io.path.createParentDirectories
import kotlin.io.path.deleteIfExists
import kotlin.io.path.outputStream

/** Raised when an extension-store request or redirect violates the egress policy. */
class ExtensionStoreEgressRefused(
    reason: String,
) : IOException(reason)

/**
 * Dedicated transport and URL policy for extension store descriptors, indexes,
 * extension lists, published icons, and published APK downloads.
 *
 * Every initial URL and every redirect hop is validated before connecting on a
 * dedicated direct [OkHttpClient] (never inheriting `CloudflareInterceptor`/
 * FlareSolverr or system SOCKS proxies):
 * - HTTPS-only when [requireHttps] is true;
 * - no embedded credentials (userinfo);
 * - no non-public / loopback / link-local / private / CGNAT addresses, checked
 *   on IP literals, every DNS lookup answer, BEFORE `Socket.connect` (catching
 *   alternative numeric IPv4 encodings OkHttp parses without calling `Dns`),
 *   and again on the connected peer socket address;
 * - direct sockets only (`Socket(Proxy.NO_PROXY)` via [DirectGuardedSocketFactory],
 *   bypassing JVM `socksProxyHost`);
 * - overall call deadline across redirects + body read, bounded redirect depth,
 *   redirect cycle rejection, and bounded payload size.
 */
class ExtensionStoreEgress(
    private val requireHttps: Boolean = true,
    private val isAllowedAddress: (InetAddress) -> Boolean = CoverEgress::isPublicAddress,
    private val maximumRedirects: Int = MAXIMUM_REDIRECTS,
    private val maximumBytes: Int = MAXIMUM_BYTES,
    private val overallTimeoutMillis: Long = DEFAULT_OVERALL_TIMEOUT_MILLIS,
) {
    /**
     * Validates a user-submitted extension store URL before fetching it.
     * Rejects non-HTTPS (when [requireHttps]), userinfo, query/fragment,
     * local/private hosts, and filenames outside the four supported catalogue formats.
     */
    fun validateSubmittedStoreUrl(rawUrl: String): HttpUrl {
        val trimmed = rawUrl.trim()
        val parsed = trimmed.toHttpUrlOrNull() ?: throw ExtensionStoreEgressRefused("Malformed store URL")
        if (parsed.encodedQuery != null || parsed.fragment != null) {
            throw ExtensionStoreEgressRefused("Store URL must not include query or fragment")
        }
        checkHop(parsed)
        if (parsed.encodedPath.endsWith("/")) {
            throw ExtensionStoreEgressRefused("Store URL must point to a catalogue file")
        }
        val filename = parsed.pathSegments.lastOrNull()?.lowercase()
        if (filename !in ALLOWED_FILENAMES) {
            throw ExtensionStoreEgressRefused("Unsupported store catalogue filename")
        }
        return parsed
    }

    /** Validates scheme, userinfo, and host/IP policy for a single HTTP hop. */
    fun checkHop(url: HttpUrl) {
        if (url.scheme != "https" && (requireHttps || url.scheme != "http")) {
            throw ExtensionStoreEgressRefused("Scheme ${url.scheme} refused")
        }
        if (url.username.isNotEmpty() || url.password.isNotEmpty()) {
            throw ExtensionStoreEgressRefused("Credentials in store URL refused")
        }
        val host = url.host.lowercase()
        if (host.isBlank()) {
            throw ExtensionStoreEgressRefused("Empty host refused")
        }
        if (requireHttps && isDisallowedLocalHostname(host)) {
            throw ExtensionStoreEgressRefused("Local host refused")
        }
        CoverEgress.literalAddress(host)?.let { addr ->
            if (!isAllowedAddress(addr)) {
                throw ExtensionStoreEgressRefused("Address refused")
            }
        }
    }

    /**
     * Performs a guarded GET for an extension-store payload, validating every
     * redirect hop and enforcing [maxBytes].
     */
    suspend fun getBytes(
        client: OkHttpClient,
        url: String,
        maxBytes: Int = maximumBytes,
    ): ByteArray =
        executeGuarded(client, url) { response ->
            val body = response.body
            val declaredLength = body.contentLength()
            if (declaredLength > maxBytes) {
                throw ExtensionStoreEgressRefused("Store payload exceeds size limit")
            }
            val bytes = body.byteStream().use { input -> input.readNBytes(maxBytes + 1) }
            if (bytes.size > maxBytes) {
                throw ExtensionStoreEgressRefused("Store payload exceeds size limit")
            }
            bytes
        }

    /**
     * Performs a guarded GET and returns a detached in-memory [Response] bounded
     * to [maxBytes] (for icon caching via `ImageResponse.getImageResponse`).
     */
    suspend fun getBoundedResponse(
        client: OkHttpClient,
        url: String,
        maxBytes: Int = MAXIMUM_ICON_BYTES,
    ): Response =
        executeGuarded(client, url) { response ->
            val body = response.body
            val declaredLength = body.contentLength()
            if (declaredLength > maxBytes) {
                throw ExtensionStoreEgressRefused("Icon payload exceeds size limit")
            }
            val bytes = body.byteStream().use { input -> input.readNBytes(maxBytes + 1) }
            if (bytes.size > maxBytes) {
                throw ExtensionStoreEgressRefused("Icon payload exceeds size limit")
            }
            val contentType = response.header("Content-Type")
            Response
                .Builder()
                .request(response.request)
                .protocol(Protocol.HTTP_1_1)
                .code(response.code)
                .message(response.message)
                .apply {
                    if (contentType != null) header("Content-Type", contentType)
                }.body(bytes.toResponseBody(contentType?.toMediaTypeOrNull()))
                .build()
        }

    /**
     * Streams a guarded GET into an operation-owned temporary staging file inside
     * [destination]'s parent directory while enforcing [maxBytes], then atomically
     * moves it to [destination]. On any failure, only the temporary staging file
     * owned by this operation is deleted — never a pre-existing [destination].
     */
    suspend fun downloadToFile(
        client: OkHttpClient,
        url: String,
        destination: Path,
        maxBytes: Long = MAXIMUM_APK_BYTES,
    ) {
        val normalizedDest = destination.toAbsolutePath().normalize()
        val parentDir = normalizedDest.parent ?: throw ExtensionStoreEgressRefused("Destination has no parent directory")
        executeGuarded(client, url) { response ->
            val body = response.body
            val declaredLength = body.contentLength()
            if (declaredLength > maxBytes) {
                throw ExtensionStoreEgressRefused("Artifact payload exceeds size limit")
            }
            parentDir.createDirectories()
            val stagingFile = Files.createTempFile(parentDir, ".egress-", ".part")
            try {
                body.byteStream().use { input ->
                    stagingFile.outputStream().buffered().use { out ->
                        val buffer = ByteArray(16 * 1024)
                        var total = 0L
                        while (true) {
                            val read = input.read(buffer)
                            if (read < 0) break
                            total += read
                            if (total > maxBytes) {
                                throw ExtensionStoreEgressRefused("Artifact payload exceeds size limit")
                            }
                            out.write(buffer, 0, read)
                        }
                    }
                }
                normalizedDest.createParentDirectories()
                try {
                    Files.move(
                        stagingFile,
                        normalizedDest,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING,
                    )
                } catch (_: AtomicMoveNotSupportedException) {
                    Files.move(stagingFile, normalizedDest, StandardCopyOption.REPLACE_EXISTING)
                }
            } catch (e: Throwable) {
                runCatching { stagingFile.deleteIfExists() }
                throw e
            }
        }
    }

    private suspend fun <T> executeGuarded(
        referenceClient: OkHttpClient,
        url: String,
        handleSuccess: (Response) -> T,
    ): T {
        if (referenceClient.proxy.let { it != null && it.type() != Proxy.Type.DIRECT }) {
            throw ExtensionStoreEgressRefused("Proxy transport refused for store fetch")
        }
        var current = url.toHttpUrlOrNull() ?: throw ExtensionStoreEgressRefused("Not an HTTP URL")
        val visited = mutableSetOf<String>()
        var redirects = 0
        val effectiveBudgetMs =
            referenceClient.callTimeoutMillis
                .takeIf { it > 0 }
                ?.toLong()
                ?.coerceAtMost(overallTimeoutMillis)
                ?: overallTimeoutMillis
        val deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(effectiveBudgetMs)

        while (true) {
            checkHop(current)
            if (!visited.add(current.toString())) {
                throw ExtensionStoreEgressRefused("Redirect cycle detected")
            }

            val remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime())
            if (remainingMs <= 0L) {
                throw IOException("Extension store fetch exceeded overall timeout")
            }

            val guard = Guard(referenceClient.dns)
            val socketFactory = DirectGuardedSocketFactory(guard)
            // Build a dedicated clean client rather than deriving from referenceClient:
            // never inherit CloudflareInterceptor/FlareSolverr (an external solver runs DNS and
            // redirects outside Guard), arbitrary caller interceptors, or system SOCKS proxies.
            // Local cookie storage and User-Agent are preserved so already-solved clearance cookies
            // continue to work without delegating store URLs outside this egress boundary.
            val connectTimeoutMs =
                referenceClient.connectTimeoutMillis
                    .toLong()
                    .coerceAtLeast(10_000L)
                    .coerceAtMost(remainingMs)
            val readTimeoutMs =
                referenceClient.readTimeoutMillis
                    .toLong()
                    .coerceAtLeast(30_000L)
                    .coerceAtMost(remainingMs)
            val writeTimeoutMs =
                referenceClient.writeTimeoutMillis
                    .toLong()
                    .coerceAtLeast(30_000L)
                    .coerceAtMost(remainingMs)
            val guardedClientBuilder =
                OkHttpClient
                    .Builder()
                    .cookieJar(referenceClient.cookieJar)
                    .callTimeout(remainingMs, TimeUnit.MILLISECONDS)
                    .connectTimeout(connectTimeoutMs, TimeUnit.MILLISECONDS)
                    .readTimeout(readTimeoutMs, TimeUnit.MILLISECONDS)
                    .writeTimeout(writeTimeoutMs, TimeUnit.MILLISECONDS)
                    .followRedirects(false)
                    .followSslRedirects(false)
                    .proxy(Proxy.NO_PROXY)
                    .socketFactory(socketFactory)
                    .dns(guard)
                    .addNetworkInterceptor(guard)
            referenceClient.interceptors
                .filterIsInstance<UserAgentInterceptor>()
                .firstOrNull()
                ?.let(guardedClientBuilder::addInterceptor)
            val guardedClient = guardedClientBuilder.build()

            val request: Request = GET(current, cache = CacheControl.FORCE_NETWORK)
            val response =
                try {
                    guardedClient.newCall(request).awaitAnyStatus()
                } catch (error: IOException) {
                    guard.refusal?.let { throw ExtensionStoreEgressRefused(it) }
                    throw error
                }

            val next =
                response.use { resp ->
                    if (resp.code in REDIRECT_CODES) {
                        val location =
                            resp.header("Location")
                                ?: throw ExtensionStoreEgressRefused("Redirect missing Location header")
                        current.resolve(location)
                            ?: throw ExtensionStoreEgressRefused("Unusable redirect location")
                    } else if (!resp.isSuccessful) {
                        throw IOException("HTTP error ${resp.code}")
                    } else {
                        return handleSuccess(resp)
                    }
                }

            if (++redirects > maximumRedirects) {
                throw ExtensionStoreEgressRefused("More than $maximumRedirects redirects")
            }
            current = next
        }
    }

    /**
     * SocketFactory creating direct [Socket] instances bound to [Proxy.NO_PROXY]
     * that validate the destination [InetAddress] BEFORE calling `super.connect`.
     * This prevents both JVM `socksProxyHost` interception and pre-connect bypasses
     * via alternative numeric IPv4 forms (e.g. `2130706433` or `0x7f000001`) that
     * OkHttp resolves without calling `Dns.lookup`.
     */
    private inner class DirectGuardedSocketFactory(
        private val guard: Guard,
    ) : SocketFactory() {
        private fun newGuardedSocket(): Socket =
            object : Socket(Proxy.NO_PROXY) {
                override fun connect(
                    endpoint: SocketAddress?,
                    timeout: Int,
                ) {
                    val inetEndpoint = endpoint as? InetSocketAddress ?: guard.refuse("Non-IP socket endpoint refused")
                    val targetAddress =
                        inetEndpoint.address
                            ?: guard.lookup(inetEndpoint.hostString).firstOrNull()
                            ?: guard.refuse("Unresolved socket endpoint refused")
                    guard.verifyAddress(targetAddress, "Connect target address refused")
                    super.connect(InetSocketAddress(targetAddress, inetEndpoint.port), timeout)
                }
            }

        override fun createSocket(): Socket = newGuardedSocket()

        override fun createSocket(
            host: String,
            port: Int,
        ): Socket = newGuardedSocket().apply { connect(InetSocketAddress(host, port)) }

        override fun createSocket(
            host: String,
            port: Int,
            localHost: InetAddress,
            localPort: Int,
        ): Socket =
            newGuardedSocket().apply {
                bind(InetSocketAddress(localHost, localPort))
                connect(InetSocketAddress(host, port))
            }

        override fun createSocket(
            host: InetAddress,
            port: Int,
        ): Socket = newGuardedSocket().apply { connect(InetSocketAddress(host, port)) }

        override fun createSocket(
            address: InetAddress,
            port: Int,
            localAddress: InetAddress,
            localPort: Int,
        ): Socket =
            newGuardedSocket().apply {
                bind(InetSocketAddress(localAddress, localPort))
                connect(InetSocketAddress(address, port))
            }
    }

    private inner class Guard(
        private val delegate: Dns,
    ) : Dns,
        Interceptor {
        @Volatile
        var refusal: String? = null
            private set

        fun refuse(reason: String): Nothing {
            refusal = reason
            throw ExtensionStoreEgressRefused(reason)
        }

        fun verifyAddress(
            address: InetAddress,
            reason: String,
        ) {
            if (!isAllowedAddress(address)) {
                refuse(reason)
            }
        }

        override fun lookup(hostname: String): List<InetAddress> {
            val addresses = delegate.lookup(hostname)
            if (addresses.isEmpty() || addresses.any { !isAllowedAddress(it) }) {
                refuse("Resolved address refused")
            }
            return addresses
        }

        override fun intercept(chain: Interceptor.Chain): Response {
            val connection = chain.connection() ?: refuse("No connection")
            val route = connection.route()
            if (route.proxy.type() != Proxy.Type.DIRECT) {
                refuse("Indirect route refused")
            }
            val plannedAddress = route.socketAddress.address ?: refuse("Unresolved peer")
            verifyAddress(plannedAddress, "Peer address refused")
            val connectedAddress =
                (connection.socket().remoteSocketAddress as? InetSocketAddress)?.address
                    ?: refuse("Unresolved connected socket")
            verifyAddress(connectedAddress, "Connected peer address refused")
            return chain.proceed(chain.request())
        }
    }

    companion object {
        const val MAXIMUM_REDIRECTS = 5
        const val MAXIMUM_BYTES = 32 * 1024 * 1024 // 32 MiB
        const val MAXIMUM_ICON_BYTES = 10 * 1024 * 1024 // 10 MiB
        const val MAXIMUM_APK_BYTES = 100L * 1024 * 1024 // 100 MiB
        const val MAXIMUM_INDEX_V2_DEPTH = 3
        const val DEFAULT_OVERALL_TIMEOUT_MILLIS = 120_000L // 2 minutes

        val ALLOWED_FILENAMES: Set<String> =
            setOf(
                "repo.json",
                "index.pb",
                "index.json",
                "index.min.json",
            )

        private val REDIRECT_CODES = setOf(301, 302, 303, 307, 308)

        fun default(): ExtensionStoreEgress = ExtensionStoreEgress()

        private fun isDisallowedLocalHostname(host: String): Boolean =
            host == "localhost" ||
                host.endsWith(".localhost") ||
                host.endsWith(".local") ||
                host.endsWith(".internal")

        /**
         * Returns a log-safe error summary that never emits untrusted payload snippets,
         * query strings, or embedded URLs from decoder or HTTP exceptions.
         */
        fun sanitizedErrorSummary(error: Throwable): String =
            when (error) {
                is ExtensionStoreEgressRefused -> "${error::class.simpleName}: ${error.message ?: "refused"}"
                else -> error::class.simpleName ?: "Exception"
            }

        /** Redacts userinfo, path, query, and fragment for safe diagnostic logs. */
        fun sanitizedHostForLog(rawUrl: String?): String {
            if (rawUrl.isNullOrBlank()) return "<empty>"
            val parsed = rawUrl.trim().toHttpUrlOrNull() ?: return "<malformed>"
            return "${parsed.scheme}://${parsed.host}"
        }

        /**
         * Returns a canonical comparison key for a store URL, normalizing known
         * GitHub raw/tree/blob aliases by path segments (including nested
         * subdirectories such as `catalogue/index.pb`) without any network call.
         */
        fun canonicalKey(rawUrl: String): String {
            val trimmed = rawUrl.trim()
            val parsed = trimmed.toHttpUrlOrNull() ?: return trimmed
            if (parsed.scheme == "https" && parsed.port == 443 && parsed.encodedQuery == null && parsed.fragment == null) {
                val host = parsed.host.lowercase()
                val segments = parsed.pathSegments
                if ((host == "github.com" || host == "www.github.com") &&
                    segments.size >= 5 &&
                    segments[2] in setOf("raw", "tree", "blob")
                ) {
                    val owner = segments[0].lowercase()
                    val repo = segments[1].lowercase()
                    val tail = dropRefsHeads(segments.drop(3))
                    if (tail.size >= 2 && tail.none { it.isEmpty() }) {
                        return "https://raw.githubusercontent.com/$owner/$repo/${tail.joinToString("/")}"
                    }
                } else if (host == "raw.githubusercontent.com" && segments.size >= 4) {
                    val owner = segments[0].lowercase()
                    val repo = segments[1].lowercase()
                    val tail = dropRefsHeads(segments.drop(2))
                    if (tail.size >= 2 && tail.none { it.isEmpty() }) {
                        return "https://raw.githubusercontent.com/$owner/$repo/${tail.joinToString("/")}"
                    }
                }
            }
            return parsed.toString()
        }

        private fun dropRefsHeads(segments: List<String>): List<String> =
            if (segments.size >= 4 && segments[0] == "refs" && segments[1] == "heads") {
                segments.drop(2)
            } else {
                segments
            }

        /**
         * Replaces the final path segment of a legacy `/index.min.json` URL with
         * `repo.json` using structured [HttpUrl] segments (preserving path case).
         */
        fun siblingRepoJsonUrl(rawUrl: String): String {
            val parsed = rawUrl.toHttpUrlOrNull() ?: throw IllegalArgumentException("Provided legacy store url is not valid")
            val segments = parsed.pathSegments
            if (segments.isEmpty() || !segments.last().equals("index.min.json", ignoreCase = true)) {
                throw IllegalArgumentException("Provided legacy store url is not valid")
            }
            return parsed
                .newBuilder()
                .setPathSegment(segments.lastIndex, "repo.json")
                .build()
                .toString()
        }

        /**
         * Returns the base URL of a legacy `/repo.json` store descriptor by removing
         * the trailing `repo.json` path segment case-insensitively (e.g. `REPO.JSON`).
         */
        fun legacyStoreBaseUrl(rawUrl: String): String {
            val parsed = rawUrl.toHttpUrlOrNull()
            if (parsed != null) {
                val segments = parsed.pathSegments
                if (segments.isNotEmpty() && segments.last().equals("repo.json", ignoreCase = true)) {
                    return parsed
                        .newBuilder()
                        .removePathSegment(segments.lastIndex)
                        .build()
                        .toString()
                        .trimEnd('/')
                }
            }
            return if (rawUrl.endsWith("/repo.json", ignoreCase = true)) {
                rawUrl.dropLast("/repo.json".length)
            } else {
                rawUrl.trimEnd('/')
            }
        }

        /**
         * Replaces the final path segment of a legacy `/repo.json` URL with
         * `index.min.json` using structured [HttpUrl] segments.
         */
        fun siblingLegacyIndexUrl(rawUrl: String): String {
            val parsed = rawUrl.toHttpUrlOrNull() ?: return legacyStoreBaseUrl(rawUrl) + "/index.min.json"
            val segments = parsed.pathSegments
            if (segments.isEmpty() || !segments.last().equals("repo.json", ignoreCase = true)) {
                return legacyStoreBaseUrl(rawUrl) + "/index.min.json"
            }
            return parsed
                .newBuilder()
                .setPathSegment(segments.lastIndex, "index.min.json")
                .build()
                .toString()
        }

        private suspend fun Call.awaitAnyStatus(): Response =
            suspendCancellableCoroutine { continuation ->
                continuation.invokeOnCancellation { runCatching { cancel() } }
                enqueue(
                    object : Callback {
                        override fun onResponse(
                            call: Call,
                            response: Response,
                        ) {
                            continuation.resume(response) { _, _, _ -> response.close() }
                        }

                        override fun onFailure(
                            call: Call,
                            e: IOException,
                        ) {
                            if (!continuation.isCancelled) continuation.resumeWithException(e)
                        }
                    },
                )
            }
    }
}
