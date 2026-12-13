/*
 * Copyright (C) Contributors to the Komu project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */
package suwayomi.tachidesk.manga.impl.extension

import app.komu.covers.CoverEgress
import eu.kanade.tachiyomi.network.GET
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
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import javax.net.SocketFactory
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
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
 * Unlike [CoverEgress], extension stores legitimately redirect across public
 * HTTPS hosts (for example `github.com/<owner>/<repo>/raw/...` redirecting to
 * `raw.githubusercontent.com` or GitHub release CDNs). Every initial URL and
 * every redirect hop is validated before connecting on a dedicated direct
 * [OkHttpClient] (never inheriting `CloudflareInterceptor`/FlareSolverr or
 * system SOCKS proxies):
 * - HTTPS-only when [requireHttps] is true;
 * - no embedded credentials (userinfo);
 * - no non-public / loopback / link-local / private / CGNAT addresses, checked
 *   on IP literals, every DNS lookup answer, the route socket address, and the
 *   actual connected socket peer address;
 * - direct sockets only (`Socket(Proxy.NO_PROXY)` via [DirectNoProxySocketFactory],
 *   bypassing JVM `socksProxyHost`);
 * - bounded redirect depth, redirect cycle rejection, and bounded payload size.
 */
class ExtensionStoreEgress(
    private val requireHttps: Boolean = true,
    private val isAllowedAddress: (InetAddress) -> Boolean = CoverEgress::isPublicAddress,
    private val maximumRedirects: Int = MAXIMUM_REDIRECTS,
    private val maximumBytes: Int = MAXIMUM_BYTES,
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
     * Streams a guarded GET directly to [destination] while enforcing [maxBytes]
     * (for published APK downloads). Deletes any partial file on failure.
     */
    suspend fun downloadToFile(
        client: OkHttpClient,
        url: String,
        destination: Path,
        maxBytes: Long = MAXIMUM_APK_BYTES,
    ) {
        executeGuarded(client, url) { response ->
            val body = response.body
            val declaredLength = body.contentLength()
            if (declaredLength > maxBytes) {
                throw ExtensionStoreEgressRefused("Artifact payload exceeds size limit")
            }
            destination.createParentDirectories()
            try {
                body.byteStream().use { input ->
                    destination.outputStream().buffered().use { out ->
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
            } catch (e: Throwable) {
                runCatching { destination.deleteIfExists() }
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

        while (true) {
            checkHop(current)
            if (!visited.add(current.toString())) {
                throw ExtensionStoreEgressRefused("Redirect cycle detected")
            }

            val guard = Guard(referenceClient.dns)
            // Build a dedicated clean client rather than deriving from referenceClient:
            // never inherit CloudflareInterceptor/FlareSolverr or system SOCKS proxies.
            val guardedClient =
                OkHttpClient
                    .Builder()
                    .connectTimeout(referenceClient.connectTimeoutMillis.toLong().coerceAtLeast(10_000L), TimeUnit.MILLISECONDS)
                    .readTimeout(referenceClient.readTimeoutMillis.toLong().coerceAtLeast(30_000L), TimeUnit.MILLISECONDS)
                    .writeTimeout(referenceClient.writeTimeoutMillis.toLong().coerceAtLeast(30_000L), TimeUnit.MILLISECONDS)
                    .followRedirects(false)
                    .followSslRedirects(false)
                    .proxy(Proxy.NO_PROXY)
                    .socketFactory(DirectNoProxySocketFactory)
                    .dns(guard)
                    .addNetworkInterceptor(guard)
                    .build()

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
     * SocketFactory creating unconnected direct [Socket] instances bound to
     * [Proxy.NO_PROXY] so JVM-level `socksProxyHost` settings cannot intercept
     * store/icon/artifact fetches.
     */
    private object DirectNoProxySocketFactory : SocketFactory() {
        override fun createSocket(): Socket = Socket(Proxy.NO_PROXY)

        override fun createSocket(
            host: String,
            port: Int,
        ): Socket = Socket(Proxy.NO_PROXY).apply { connect(InetSocketAddress(host, port)) }

        override fun createSocket(
            host: String,
            port: Int,
            localHost: InetAddress,
            localPort: Int,
        ): Socket =
            Socket(Proxy.NO_PROXY).apply {
                bind(InetSocketAddress(localHost, localPort))
                connect(InetSocketAddress(host, port))
            }

        override fun createSocket(
            host: InetAddress,
            port: Int,
        ): Socket = Socket(Proxy.NO_PROXY).apply { connect(InetSocketAddress(host, port)) }

        override fun createSocket(
            address: InetAddress,
            port: Int,
            localAddress: InetAddress,
            localPort: Int,
        ): Socket =
            Socket(Proxy.NO_PROXY).apply {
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

        private fun refuse(reason: String): Nothing {
            refusal = reason
            throw ExtensionStoreEgressRefused(reason)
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
            if (!isAllowedAddress(plannedAddress)) {
                refuse("Peer address refused")
            }
            val connectedAddress =
                (connection.socket().remoteSocketAddress as? InetSocketAddress)?.address
                    ?: refuse("Unresolved connected socket")
            if (!isAllowedAddress(connectedAddress)) {
                refuse("Connected peer address refused")
            }
            return chain.proceed(chain.request())
        }
    }

    companion object {
        const val MAXIMUM_REDIRECTS = 5
        const val MAXIMUM_BYTES = 32 * 1024 * 1024 // 32 MiB
        const val MAXIMUM_ICON_BYTES = 10 * 1024 * 1024 // 10 MiB
        const val MAXIMUM_APK_BYTES = 100L * 1024 * 1024 // 100 MiB
        const val MAXIMUM_INDEX_V2_DEPTH = 3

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
         * Replaces the final path segment of a legacy `/repo.json` URL with
         * `index.min.json` using structured [HttpUrl] segments.
         */
        fun siblingLegacyIndexUrl(rawUrl: String): String {
            val parsed = rawUrl.toHttpUrlOrNull() ?: return rawUrl.removeSuffix("/repo.json") + "/index.min.json"
            val segments = parsed.pathSegments
            if (segments.isEmpty() || !segments.last().equals("repo.json", ignoreCase = true)) {
                return rawUrl.removeSuffix("/repo.json") + "/index.min.json"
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
