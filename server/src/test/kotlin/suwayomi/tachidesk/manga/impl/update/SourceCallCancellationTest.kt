package suwayomi.tachidesk.manga.impl.update

import eu.kanade.tachiyomi.network.GET
import eu.kanade.tachiyomi.network.awaitSuccess
import eu.kanade.tachiyomi.network.interceptor.CoroutineCallCancellationInterceptor
import eu.kanade.tachiyomi.network.interceptor.runBlockingWithCallOwner
import eu.kanade.tachiyomi.network.interceptor.withCancellableCalls
import eu.kanade.tachiyomi.network.interceptor.withoutCallOwner
import eu.kanade.tachiyomi.source.model.SManga
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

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
    // A cancelled source call fails its coroutine with the call's IOException
    // (the updater turns that into the cancellation); these tests expect it.
    // Its own I/O threads: two parsers block at once, whatever the pool's limit.
    @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO.limitedParallelism(8) + CoroutineExceptionHandler { _, _ -> })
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

    private fun waitUntil(condition: () -> Boolean) {
        val deadline = System.currentTimeMillis() + 10_000
        while (!condition()) {
            check(System.currentTimeMillis() < deadline) { "timed out" }
            Thread.sleep(5)
        }
    }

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
        server.awaitServed(1)

        update.cancel()

        assertNotNull(update.joinWithin(3_000), "the update ends within the bound")
        server.awaitClosedByClient(1, 3_000)
    }

    @Test
    fun `cancellation reaches a call reading its body inside the Rx subscription`() {
        val source = StallingSource(server.baseUrl, "/stall-body", clientOverride = client(cancellable = false))
        val update = scope.launch { source.getMangaUpdate(manga, emptyList(), fetchDetails = true, fetchChapters = true) }
        server.awaitServed(2)
        // Both parsers are reading the bodies the server never finishes.
        waitUntil { source.parsing.get() == 2 }
        Thread.sleep(100)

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
        server.awaitServed(2)
        assertEquals(listOf("/page", "/stall"), server.paths.toList())

        update.cancel()

        assertNotNull(update.joinWithin(3_000), "the update ends within the bound")
        server.awaitClosedByClient(1, 3_000)
    }

    @Test
    fun `cancellation reaches a body read after an asynchronous call`() {
        // A suspend source: `awaitSuccess()` (enqueued on OkHttp's threads), then a blocking body read.
        val client = client(cancellable = true)
        val reading = java.util.concurrent.CountDownLatch(1)
        val update =
            scope.launch {
                withCancellableCalls {
                    val body =
                        client
                            .newCall(GET(server.baseUrl + "/stall-body"))
                            .awaitSuccess()
                            .body
                            .source()
                    body.require(1) // the first bytes of the body have arrived
                    reading.countDown()
                    body.readUtf8()
                }
            }
        server.awaitServed(1)
        assertTrue(reading.await(10, TimeUnit.SECONDS), "the body read started")
        Thread.sleep(100)

        update.cancel()

        assertNotNull(update.joinWithin(3_000), "the read ends within the bound")
        server.awaitClosedByClient(1, 3_000)
    }

    @Test
    fun `cancellation reaches a body read after a direct execute`() {
        // No Rx and no await: the interceptor's binding alone must outlive the headers.
        val client = client(cancellable = true)
        val reading = java.util.concurrent.CountDownLatch(1)
        val update =
            scope.launch {
                withCancellableCalls {
                    val body =
                        client
                            .newCall(GET(server.baseUrl + "/stall-body"))
                            .execute()
                            .body
                            .source()
                    body.require(1)
                    reading.countDown()
                    body.readUtf8()
                }
            }
        assertTrue(reading.await(10, TimeUnit.SECONDS), "the body read started")
        Thread.sleep(100)

        update.cancel()

        assertNotNull(update.joinWithin(3_000), "the read ends within the bound")
        server.awaitClosedByClient(1, 3_000)
    }

    @Test
    fun `an enqueued call's interceptor waits are cancelled with the owner`() {
        // As the Cloudflare interceptor does on OkHttp's thread for an `awaitSuccess()` call:
        // it waits for suspend work of its own with runBlockingWithCallOwner.
        val waiting = java.util.concurrent.CountDownLatch(1)
        val waitEnded = java.util.concurrent.CountDownLatch(1)
        // Ends the wait if the owner never does, so a failing run leaves no thread behind.
        val fallback = kotlinx.coroutines.CompletableDeferred<Unit>()
        val client =
            client(cancellable = true)
                .newBuilder()
                .addInterceptor { chain ->
                    try {
                        runBlockingWithCallOwner {
                            waiting.countDown()
                            fallback.await()
                        }
                    } finally {
                        waitEnded.countDown()
                    }
                    chain.proceed(chain.request())
                }.build()
        val update =
            scope.launch {
                withCancellableCalls { client.newCall(GET(server.baseUrl + "/text")).awaitSuccess() }
            }
        assertTrue(waiting.await(10, TimeUnit.SECONDS), "the interceptor waits")

        update.cancel()

        // The caller's coroutine ends at once either way; the interceptor's thread must end too.
        try {
            assertTrue(waitEnded.await(3, TimeUnit.SECONDS), "the interceptor's wait ended with the owner")
            assertNotNull(update.joinWithin(3_000))
        } finally {
            fallback.complete(Unit)
        }
    }

    @Test
    fun `a call that completed is never cancelled when its owner ends`() {
        val client = client(cancellable = true)
        val call = client.newCall(GET(server.baseUrl + "/text"))
        val response = runBlocking { withCancellableCalls { call.execute() } }

        // The owner has completed normally: the call is not cancelled, and its body reads in full.
        assertTrue(!call.isCanceled())
        assertEquals("hello", response.body.string())
    }

    @Test
    fun `a body read to its length is released before its owner is cancelled`() {
        val client = client(cancellable = true)
        val call = client.newCall(GET(server.baseUrl + "/text"))
        val read = java.util.concurrent.CountDownLatch(1)
        val owner =
            scope.launch {
                withCancellableCalls {
                    val body = call.execute().body.source()
                    // Exactly Content-Length bytes, no EOF read and no close: a parser that moves on.
                    assertEquals("hello", body.readUtf8(5))
                    read.countDown()
                    kotlinx.coroutines.awaitCancellation()
                }
            }
        assertTrue(read.await(10, TimeUnit.SECONDS))

        owner.cancel()

        assertNotNull(owner.joinWithin(3_000))
        assertTrue(!call.isCanceled(), "a finished call is not cancelled with its owner")
    }

    @Test
    fun `a call in a section that must finish is not cancelled with its owner`() {
        val client = client(cancellable = true)
        val update =
            scope.launch {
                withCancellableCalls {
                    withContext(NonCancellable + withoutCallOwner()) {
                        client.newCall(GET(server.baseUrl + "/stall")).execute().close()
                    }
                }
            }
        server.awaitServed(1)

        update.cancel()

        assertNull(update.joinWithin(1_000), "the protected call goes on")
        server.close()
        assertNotNull(update.joinWithin(3_000))
    }

    @Test
    fun `without an owner a nested blocking call outlives the cancellation`() {
        // The control for the test above: the interceptor is what reaches it.
        val source =
            StallingSource(server.baseUrl, "/page", nestedPath = "/stall", clientOverride = client(cancellable = true))
        val update = scope.launch { source.getMangaUpdate(manga, emptyList(), fetchDetails = false, fetchChapters = true) }
        server.awaitServed(2)

        update.cancel()

        assertNull(update.joinWithin(1_000), "nothing cancels the nested call")
        server.close()
        assertNotNull(update.joinWithin(3_000))
    }
}
