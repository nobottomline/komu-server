package eu.kanade.tachiyomi.network.interceptor

import kotlinx.coroutines.DisposableHandle
import kotlinx.coroutines.InternalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.asContextElement
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import okhttp3.Interceptor
import okhttp3.MediaType
import okhttp3.Response
import okhttp3.ResponseBody
import okio.Buffer
import okio.BufferedSource
import okio.ForwardingSource
import okio.buffer

/**
 * Komu: the job that owns the blocking calls made on the current thread, set
 * only inside [withCancellableCalls].
 */
private val callOwner = ThreadLocal<Job?>()

/**
 * Komu: cancels a blocking OkHttp call when the coroutine that made it is
 * cancelled.
 *
 * Extensions run `Call.execute()` on the coroutine's own thread: inside an Rx
 * subscription, directly in a suspend override, or nested in a parser that
 * fetches a second page. A blocking call has no coroutine handle, so
 * cancelling the coroutine leaves it running until its timeouts (30 s per
 * read, 2 min per call). Inside [withCancellableCalls], every call made on
 * the owning coroutine's threads is cancelled with its job, which aborts the
 * connect, the headers and the body read alike. The binding ends when the
 * call fails or its body is closed or read to the end.
 *
 * Without an owner (every caller outside [withCancellableCalls], and OkHttp's
 * own dispatcher threads) the interceptor only proceeds.
 */
class CoroutineCallCancellationInterceptor : Interceptor {
    @OptIn(InternalCoroutinesApi::class)
    override fun intercept(chain: Interceptor.Chain): Response {
        val owner = callOwner.get() ?: return chain.proceed(chain.request())
        val call = chain.call()
        // `onCancelling`: at once, not when the owner's children are done.
        // `invokeImmediately`: an owner already cancelling cancels the call
        // before it starts. A normal completion (null cause) cancels nothing.
        val binding =
            owner.invokeOnCompletion(onCancelling = true, invokeImmediately = true) { cause ->
                if (cause != null) call.cancel()
            }
        val response =
            try {
                chain.proceed(chain.request())
            } catch (e: Throwable) {
                binding.dispose()
                throw e
            }
        return response.newBuilder().body(BindingReleasingBody(response.body, binding)).build()
    }
}

/** A response body that releases [binding] once it is closed or read to the end. */
private class BindingReleasingBody(
    private val delegate: ResponseBody,
    private val binding: DisposableHandle,
) : ResponseBody() {
    private val source: BufferedSource by lazy {
        object : ForwardingSource(delegate.source()) {
            override fun read(
                sink: Buffer,
                byteCount: Long,
            ): Long = super.read(sink, byteCount).also { if (it == -1L) binding.dispose() }

            override fun close() {
                binding.dispose()
                super.close()
            }
        }.buffer()
    }

    override fun contentType(): MediaType? = delegate.contentType()

    override fun contentLength(): Long = delegate.contentLength()

    override fun source(): BufferedSource = source
}

/**
 * Komu: runs [block] so that the blocking OkHttp calls it makes on its own
 * threads are cancelled when it is cancelled (see
 * [CoroutineCallCancellationInterceptor]). The owner is a job of this call
 * alone, so a binding a body never released ends with [block].
 */
suspend fun <T> withCancellableCalls(block: suspend () -> T): T =
    coroutineScope {
        withContext(callOwner.asContextElement(coroutineContext.job)) { block() }
    }
