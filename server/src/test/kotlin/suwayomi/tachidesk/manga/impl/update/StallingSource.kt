package suwayomi.tachidesk.manga.impl.update

import eu.kanade.tachiyomi.network.GET
import eu.kanade.tachiyomi.source.model.SChapter
import eu.kanade.tachiyomi.source.model.SManga
import eu.kanade.tachiyomi.source.online.HttpSource
import okhttp3.Headers
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import java.io.Closeable
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread

/**
 * A loopback HTTP server whose responses never finish, to hold a source's
 * call open until the client gives up on it.
 *
 * - `/stall`: reads the request and never answers;
 * - `/stall-body`: answers the headers and the start of a long body, then stops;
 * - `/text`: a complete page reading `hello`;
 * - anything else: a complete, empty page.
 *
 * It counts the connections it accepted, the requests it read (after their
 * response head, if any, was sent) and the connections the client closed.
 */
class StallingHttpServer : Closeable {
    // IPv4 loopback explicitly: the URL below names it, whatever the JVM prefers.
    private val server = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
    private val sockets = CopyOnWriteArrayList<Socket>()
    val accepted = AtomicInteger()
    val served = AtomicInteger()
    val closedByClient = AtomicInteger()
    val paths = CopyOnWriteArrayList<String>()

    val baseUrl = "http://127.0.0.1:${server.localPort}"

    init {
        thread(isDaemon = true, name = "stalling-http-accept") {
            while (!server.isClosed) {
                val socket = runCatching { server.accept() }.getOrNull() ?: break
                sockets += socket
                accepted.incrementAndGet()
                thread(isDaemon = true, name = "stalling-http-connection") { serve(socket) }
            }
        }
    }

    private fun serve(socket: Socket) {
        try {
            val input = socket.getInputStream()
            val head = StringBuilder()
            while (!head.endsWith("\r\n\r\n")) {
                val byte = input.read()
                if (byte < 0) return
                head.append(byte.toChar())
            }
            val path = head.lineSequence().first().split(" ")[1]
            paths += path
            val output = socket.getOutputStream()
            when (path) {
                "/stall" -> {
                    served.incrementAndGet()
                }

                "/stall-body" -> {
                    output.write(STALLED_BODY_HEAD.toByteArray())
                    output.flush()
                    served.incrementAndGet()
                }

                else -> {
                    output.write((if (path == "/text") TEXT_PAGE else EMPTY_PAGE).toByteArray())
                    output.flush()
                    served.incrementAndGet()
                    return
                }
            }
            // Held until the client closes the connection.
            while (input.read() >= 0) {
                // a stalled response ignores anything more the client sends
            }
            closedByClient.incrementAndGet()
        } catch (_: Exception) {
            closedByClient.incrementAndGet()
        }
    }

    fun awaitAccepted(
        count: Int,
        timeoutMillis: Long = 10_000,
    ) = awaitCount(accepted, count, timeoutMillis)

    fun awaitServed(
        count: Int,
        timeoutMillis: Long = 10_000,
    ) = awaitCount(served, count, timeoutMillis)

    fun awaitClosedByClient(
        count: Int,
        timeoutMillis: Long = 10_000,
    ) = awaitCount(closedByClient, count, timeoutMillis)

    private fun awaitCount(
        counter: AtomicInteger,
        count: Int,
        timeoutMillis: Long,
    ) {
        val deadline = System.currentTimeMillis() + timeoutMillis
        while (counter.get() < count) {
            check(System.currentTimeMillis() < deadline) { "timed out waiting for $count (have ${counter.get()})" }
            Thread.sleep(5)
        }
    }

    override fun close() {
        server.close()
        sockets.forEach { runCatching { it.close() } }
    }

    private companion object {
        const val STALLED_BODY_HEAD = "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 1000000\r\n\r\n<html>"
        const val EMPTY_PAGE = "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        const val TEXT_PAGE = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello"
    }
}

/**
 * A source on the upstream `HttpSource` defaults: `getMangaUpdate` goes
 * through the Rx `fetchMangaDetails`/`fetchChapterList`, which run
 * `Call.execute()`, the body read and the parse inside `subscribe`.
 *
 * Its details and chapter list come from [path]; when [nestedPath] is set,
 * the chapter list parser fetches a second page from it with a blocking
 * `execute()`, as many extensions do. [parsing] counts the parsers that
 * started reading a body.
 */
@Suppress("OVERRIDE_DEPRECATION")
open class StallingSource(
    override val baseUrl: String,
    private val path: String,
    private val nestedPath: String? = null,
    private val clientOverride: OkHttpClient? = null,
    override val name: String = "Stalling source",
) : HttpSource() {
    override val lang = "en"
    override val supportsLatest = false
    override val client: OkHttpClient get() = clientOverride ?: super.client
    val parsing = AtomicInteger()

    // No container needed: the default builder asks NetworkHelper for a user agent.
    override fun headersBuilder(): Headers.Builder = Headers.Builder()

    override fun mangaDetailsRequest(manga: SManga): Request = GET(baseUrl + path, headers)

    override fun mangaDetailsParse(response: Response): SManga {
        parsing.incrementAndGet()
        response.body.string()
        return SManga.create().apply { title = "Stalling title" }
    }

    override fun chapterListRequest(manga: SManga): Request = GET(baseUrl + path, headers)

    override fun chapterListParse(response: Response): List<SChapter> {
        parsing.incrementAndGet()
        response.body.string()
        nestedPath?.let { nested -> client.newCall(GET(baseUrl + nested, headers)).execute().use { it.body.string() } }
        return listOf(
            SChapter.create().apply {
                url = "/chapter/1"
                name = "Chapter 1"
            },
        )
    }

    override fun popularMangaRequest(page: Int): Request = throw UnsupportedOperationException()

    override fun popularMangaParse(response: Response) = throw UnsupportedOperationException()

    override fun searchMangaRequest(
        page: Int,
        query: String,
        filters: eu.kanade.tachiyomi.source.model.FilterList,
    ): Request = throw UnsupportedOperationException()

    override fun searchMangaParse(response: Response) = throw UnsupportedOperationException()

    override fun latestUpdatesRequest(page: Int): Request = throw UnsupportedOperationException()

    override fun latestUpdatesParse(response: Response) = throw UnsupportedOperationException()

    override fun pageListParse(response: Response) = throw UnsupportedOperationException()

    override fun imageUrlParse(response: Response) = throw UnsupportedOperationException()
}

/** A source that only answers [getMangaUpdate]. */
abstract class UpdateOnlySource : eu.kanade.tachiyomi.source.Source {
    override val lang = "en"
    override val supportsLatest = false

    override suspend fun getPopularManga(page: Int) = throw UnsupportedOperationException()

    override suspend fun getLatestUpdates(page: Int) = throw UnsupportedOperationException()

    override suspend fun getSearchManga(
        page: Int,
        query: String,
        filters: eu.kanade.tachiyomi.source.model.FilterList,
    ) = throw UnsupportedOperationException()

    override suspend fun getPageList(chapter: SChapter) = throw UnsupportedOperationException()
}
