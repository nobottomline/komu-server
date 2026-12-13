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
import okhttp3.Call
import okhttp3.Callback
import okhttp3.Dns
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.Interceptor
import okhttp3.OkHttpClient
import okhttp3.Response
import java.io.IOException
import java.net.InetAddress
import java.net.Proxy
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/** Raised when an extension-store request or redirect violates the egress policy. */
class ExtensionStoreEgressRefused(
    reason: String,
) : IOException(reason)

/**
 * Transport and URL policy for extension store descriptors, indexes, and
 * extension lists.
 *
 * Unlike [CoverEgress], extension stores legitimately redirect across public
 * HTTPS hosts (for example `github.com/<owner>/<repo>/raw/...` redirecting to
 * `raw.githubusercontent.com` or a CDN). Every initial URL and every redirect
 * hop is still validated before connecting:
 * - HTTPS-only when [requireHttps] is true;
 * - no embedded credentials (userinfo);
 * - no non-public / loopback / link-local / private / CGNAT addresses, checked
 *   both on IP literals, on every DNS lookup answer, and on the connected peer
 *   socket address;
 * - direct connections only (`Proxy.NO_PROXY`);
 * - bounded redirect depth, redirect cycle rejection, and bounded response size.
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
     * redirect hop and enforcing [maximumBytes].
     */
    suspend fun getBytes(
        client: OkHttpClient,
        url: String,
    ): ByteArray {
        if (client.proxy.let { it != null && it.type() != Proxy.Type.DIRECT }) {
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

            val guard = Guard(client.dns)
            val guardedClient =
                client
                    .newBuilder()
                    .followRedirects(false)
                    .followSslRedirects(false)
                    .proxy(Proxy.NO_PROXY)
                    .dns(guard)
                    .addNetworkInterceptor(guard)
                    .build()

            val response =
                try {
                    guardedClient.newCall(GET(current)).awaitAnyStatus()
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
                        val body = resp.body
                        val declaredLength = body.contentLength()
                        if (declaredLength > maximumBytes) {
                            throw ExtensionStoreEgressRefused("Store payload exceeds size limit")
                        }
                        val bytes = body.byteStream().use { input -> input.readNBytes(maximumBytes + 1) }
                        if (bytes.size > maximumBytes) {
                            throw ExtensionStoreEgressRefused("Store payload exceeds size limit")
                        }
                        return bytes
                    }
                }

            if (++redirects > maximumRedirects) {
                throw ExtensionStoreEgressRefused("More than $maximumRedirects redirects")
            }
            current = next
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
            val route = chain.connection()?.route() ?: refuse("No connection route")
            if (route.proxy.type() != Proxy.Type.DIRECT) {
                refuse("Indirect route refused")
            }
            val address = route.socketAddress.address ?: refuse("Unresolved peer")
            if (!isAllowedAddress(address)) {
                refuse("Peer address refused")
            }
            return chain.proceed(chain.request())
        }
    }

    companion object {
        const val MAXIMUM_REDIRECTS = 5
        const val MAXIMUM_BYTES = 32 * 1024 * 1024 // 32 MiB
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

        /**
         * Returns a canonical comparison key for a store URL, normalizing known
         * GitHub raw/tree/blob aliases to a single key without any network call.
         */
        fun canonicalKey(rawUrl: String): String {
            val trimmed = rawUrl.trim()
            val parsed = trimmed.toHttpUrlOrNull() ?: return trimmed
            val match = repoMatchRegex.matchEntire(parsed.toString())
            if (match != null) {
                val owner = match.groupValues[2].lowercase()
                val repo = match.groupValues[3].lowercase()
                val branch = match.groupValues.getOrNull(4)?.ifBlank { null }
                val file = match.groupValues.getOrNull(5)?.ifBlank { null }
                if (branch != null && file != null) {
                    return "https://raw.githubusercontent.com/$owner/$repo/$branch/$file"
                }
            }
            return parsed.toString()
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
