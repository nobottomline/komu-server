package suwayomi.tachidesk.manga.impl.update

import eu.kanade.tachiyomi.network.interceptor.CoroutineCallCancellationInterceptor
import eu.kanade.tachiyomi.network.interceptor.withCancellableCalls
import eu.kanade.tachiyomi.source.model.SManga
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/**
 * Komu: cancelling the coroutine that runs a source's update reaches the
 * source's HTTP call, wherever it blocks: waiting for the headers or reading
 * the body inside an Rx subscription, or in a second blocking call made by
 * the parser.
 *
 * Every client here allows a minute per read, so a call that is not
 * cancelled outlives the bound these tests wait.
 */
class SourceCallCancellationTest {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val server = StallingHttpServer()

    @AfterEach
    fun cleanup() {
        scope.cancel()
        server.close()
    }

    private fun client(cancellable: Boolean) =
        OkHttpClient
            .Builder()
            .readTimeout(60, TimeUnit.SECONDS)
            .callTimeout(5, TimeUnit.MINUTES)
            .apply { if (cancellable) addInterceptor(CoroutineCallCancellationInterceptor()) }
            .build()

    private val manga = SManga.create().apply { url = "/title" }

    private fun Job.joinWithin(millis: Long): Long? =
        runBlocking {
            val started = System.nanoTime()
            withTimeoutOrNull(millis) { join() }?.let { (System.nanoTime() - started) / 1_000_000 }
        }

    @Test
    fun `cancellation reaches a call blocked on its headers inside the Rx subscription`() {
        // No call-cancellation interceptor: the Rx bridge alone must reach the call.
        val source = StallingSource(server.baseUrl, "/stall", clientOverride = client(cancellable = false))
        val update = scope.launch { source.getMangaUpdate(manga, emptyList(), fetchDetails = false, fetchChapters = true) }
        server.awaitAccepted(1)

        update.cancel()

        assertNotNull(update.joinWithin(3_000), "the update ends within the bound")
        server.awaitClosedByClient(1, 3_000)
    }

    @Test
    fun `cancellation reaches a call reading its body inside the Rx subscription`() {
        val source = StallingSource(server.baseUrl, "/stall-body", clientOverride = client(cancellable = false))
        val update = scope.launch { source.getMangaUpdate(manga, emptyList(), fetchDetails = true, fetchChapters = true) }
        server.awaitAccepted(2)
        // Both parsers are reading the bodies the server never finishes.
        Thread.sleep(200)

        update.cancel()

        assertNotNull(update.joinWithin(3_000), "the update ends within the bound")
        server.awaitClosedByClient(2, 3_000)
    }

    @Test
    fun `cancellation reaches a nested blocking call made by the parser`() {
        val source =
            StallingSource(server.baseUrl, "/page", nestedPath = "/stall", clientOverride = client(cancellable = true))
        val update =
            scope.launch {
                withCancellableCalls { source.getMangaUpdate(manga, emptyList(), fetchDetails = false, fetchChapters = true) }
            }
        server.awaitAccepted(2)
        assertEquals(listOf("/page", "/stall"), server.paths.toList())

        update.cancel()

        assertNotNull(update.joinWithin(3_000), "the update ends within the bound")
        server.awaitClosedByClient(1, 3_000)
    }

    @Test
    fun `without an owner a nested blocking call outlives the cancellation`() {
        // The control for the test above: the interceptor is what reaches it.
        val source =
            StallingSource(server.baseUrl, "/page", nestedPath = "/stall", clientOverride = client(cancellable = true))
        val update = scope.launch { source.getMangaUpdate(manga, emptyList(), fetchDetails = false, fetchChapters = true) }
        server.awaitAccepted(2)

        update.cancel()

        assertNull(update.joinWithin(1_000), "nothing cancels the nested call")
        server.close()
        assertNotNull(update.joinWithin(3_000))
    }
}
