package eu.kanade.tachiyomi.network.interceptor

import kotlinx.coroutines.InternalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.asContextElement
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import okhttp3.Interceptor
import okhttp3.Response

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
 * connect, the headers and the body read alike.
 *
 * Without an owner (every caller outside [withCancellableCalls], and OkHttp's
 * own dispatcher threads) the interceptor only proceeds.
 */
class CoroutineCallCancellationInterceptor : Interceptor {
    @OptIn(InternalCoroutinesApi::class)
    override fun intercept(chain: Interceptor.Chain): Response {
        // `invokeImmediately`: an owner that is already cancelling cancels
        // the call before it starts. The handle lives as long as the owner,
        // which [withCancellableCalls] scopes to one piece of work.
        callOwner.get()?.invokeOnCompletion(onCancelling = true, invokeImmediately = true) {
            chain.call().cancel()
        }
        return chain.proceed(chain.request())
    }
}

/**
 * Komu: runs [block] so that the blocking OkHttp calls it makes on its own
 * threads are cancelled when it is cancelled (see
 * [CoroutineCallCancellationInterceptor]). The owner is a job of this call
 * alone, so its cancellation handlers are released when [block] returns.
 */
suspend fun <T> withCancellableCalls(block: suspend () -> T): T =
    coroutineScope {
        withContext(callOwner.asContextElement(coroutineContext.job)) { block() }
    }
