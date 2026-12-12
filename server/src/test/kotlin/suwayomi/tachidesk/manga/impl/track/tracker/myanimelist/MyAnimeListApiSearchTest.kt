package suwayomi.tachidesk.manga.impl.track.tracker.myanimelist

import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import okhttp3.Interceptor
import okhttp3.OkHttpClient
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.graphql.queries.TrackQuery
import suwayomi.tachidesk.manga.impl.track.Track
import java.net.InetAddress
import java.net.InetSocketAddress
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class MyAnimeListApiSearchTest {
    private lateinit var server: HttpServer
    private val capturedQueries = CopyOnWriteArrayList<String?>()
    private val json = Json { ignoreUnknownKeys = true }

    @BeforeEach
    fun setUp() {
        capturedQueries.clear()
        server =
            HttpServer.create(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0).apply {
                createContext("/v2/manga") { exchange ->
                    val path = exchange.requestURI.path
                    val responseBody =
                        if (path == "/v2/manga") {
                            capturedQueries.add(exchange.requestURI.rawQuery)
                            """{"data":[{"node":{"id":2,"title":"Berserk"}}]}"""
                        } else {
                            """
                            {
                              "id": 2,
                              "title": "Berserk",
                              "synopsis": "Guts",
                              "num_chapters": 376,
                              "mean": 9.47,
                              "main_picture": {"large": "https://cdn.example/berserk.jpg"},
                              "status": "currently_publishing",
                              "media_type": "manga",
                              "start_date": "1989-08-25"
                            }
                            """.trimIndent()
                        }
                    val bytes = responseBody.toByteArray()
                    exchange.responseHeaders.add("Content-Type", "application/json")
                    exchange.sendResponseHeaders(200, bytes.size.toLong())
                    exchange.responseBody.use { it.write(bytes) }
                }
                start()
            }
    }

    @AfterEach
    fun tearDown() {
        server.stop(0)
    }

    private fun newApi(): MyAnimeListApi {
        val passthrough = Interceptor { chain -> chain.proceed(chain.request()) }
        val baseUrl = "http://127.0.0.1:${server.address.port}/v2"
        return MyAnimeListApi(
            client = OkHttpClient(),
            interceptor = passthrough,
            baseApiUrl = baseUrl,
            jsonProvider = { json },
        )
    }

    @Test
    fun `default search omits nsfw query parameter`() =
        runBlocking {
            val results = newApi().search("berserk")
            assertEquals(1, results.size)
            assertEquals("Berserk", results.single().title)
            val query = capturedQueries.single()
            assertEquals("q=berserk", query)
            assertFalse(query.orEmpty().contains("nsfw"))
        }

    @Test
    fun `search with allowNsfw false omits nsfw query parameter`() =
        runBlocking {
            newApi().search("berserk", allowNsfw = false)
            val query = capturedQueries.single()
            assertEquals("q=berserk", query)
            assertFalse(query.orEmpty().contains("nsfw"))
        }

    @Test
    fun `search with allowNsfw true appends nsfw=true`() =
        runBlocking {
            val results = newApi().search("berserk", allowNsfw = true)
            assertEquals(1, results.size)
            val params =
                capturedQueries
                    .single()
                    .orEmpty()
                    .split("&")
                    .associate {
                        val parts = it.split("=", limit = 2)
                        parts[0] to parts.getOrNull(1)
                    }
            assertEquals("berserk", params["q"])
            assertEquals("true", params["nsfw"])
        }

    @Test
    fun `SearchInput deserialization defaults allowNsfw to false and accepts explicit true`() {
        val legacy = json.decodeFromString<Track.SearchInput>("""{"trackerId":1,"title":"berserk"}""")
        assertFalse(legacy.allowNsfw)
        assertNull(capturedQueries.firstOrNull())

        val optedIn = json.decodeFromString<Track.SearchInput>("""{"trackerId":1,"title":"berserk","allowNsfw":true}""")
        assertTrue(optedIn.allowNsfw)

        val gqlDefault = TrackQuery.SearchTrackerInput(trackerId = 1, query = "berserk")
        assertNull(gqlDefault.allowNsfw)
        val gqlOptIn = TrackQuery.SearchTrackerInput(trackerId = 1, query = "berserk", allowNsfw = true)
        assertEquals(true, gqlOptIn.allowNsfw)
    }
}
