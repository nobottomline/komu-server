package eu.kanade.tachiyomi.network.interceptor

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.DisposableHandle
import kotlinx.coroutines.InternalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asContextElement
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import okhttp3.Call
import okhttp3.Interceptor
import okhttp3.MediaType
import okhttp3.Response
import okhttp3.ResponseBody
import okio.Buffer
import okio.BufferedSource
import okio.ForwardingSource
import okio.buffer
import java.util.concurrent.ConcurrentHashMap
import java.io.IOException
import kotlin.coroutines.CoroutineContext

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
 * call fails or its body is closed, read to the end or fails to read.
 * (`Call.await()` binds the body it hands back to the same owner.)
 *
 * Without an owner (every caller outside [withCancellableCalls], and OkHttp's
 * own dispatcher threads) the interceptor only proceeds.
 */
class CoroutineCallCancellationInterceptor : Interceptor {
    override fun intercept(chain: Interceptor.Chain): Response {
        val threadOwner = callOwner.get()
        val owner = threadOwner ?: enqueuedOwners[chain.call()] ?: return chain.proceed(chain.request())
        val binding = owner.bind(chain.call())
        // An enqueued call runs its interceptors on OkHttp's thread: the call's
        // owner is that thread's owner while they run, so their own waits (a
        // Cloudflare challenge) end with it too.
        if (threadOwner == null) callOwner.set(owner)
        val response =
            try {
                chain.proceed(chain.request())
            } catch (e: Throwable) {
                binding.dispose()
                throw e
            } finally {
                if (threadOwner == null) callOwner.remove()
            }
        return response.releasing(binding)
    }
}

/** Komu: the owners of calls enqueued by `Call.await()`, until they answer or fail. */
private val enqueuedOwners = ConcurrentHashMap<Call, Job>()

/** Komu: records [owner] for this call before it is enqueued; [releaseOwner] ends it. */
internal fun Call.ownedBy(owner: Job?) {
    if (owner != null) enqueuedOwners[this] = owner
}

internal fun Call.releaseOwner() {
    enqueuedOwners.remove(this)
}

/** Komu: the owner of the blocking calls made on the current thread, if any. */
internal fun currentCallOwner(): Job? = callOwner.get()

/** Komu: [response] with its body bound to this owner (see [CoroutineCallCancellationInterceptor]). */
internal fun Job.bindBody(
    call: Call,
    response: Response,
): Response = response.releasing(bind(call))

/**
 * Cancels [call] when this job is cancelled: at once (`onCancelling`, not
 * when its children are done), and before the call starts if the job is
 * already cancelling (`invokeImmediately`). A normal completion (null
 * cause) cancels nothing.
 */
@OptIn(InternalCoroutinesApi::class)
private fun Job.bind(call: Call): DisposableHandle =
    invokeOnCompletion(onCancelling = true, invokeImmediately = true) { cause ->
        if (cause != null) call.cancel()
    }

private fun Response.releasing(binding: DisposableHandle): Response = newBuilder().body(BindingReleasingBody(body, binding)).build()

/**
 * A response body that releases [binding] once it is closed, read to the end
 * (EOF, or its known length) or fails to read; an empty one at once.
 */
private class BindingReleasingBody(
    private val delegate: ResponseBody,
    private val binding: DisposableHandle,
) : ResponseBody() {
    private val length = delegate.contentLength()

    init {
        if (length == 0L) binding.dispose()
    }

    private val source: BufferedSource by lazy {
        object : ForwardingSource(delegate.source()) {
            private var total = 0L

            override fun read(
                sink: Buffer,
                byteCount: Long,
            ): Long {
                val read =
                    try {
                        super.read(sink, byteCount)
                    } catch (e: IOException) {
                        binding.dispose()
                        throw e
                    }
                if (read == -1L) {
                    binding.dispose()
                } else {
                    total += read
                    if (length in 0..total) binding.dispose()
                }
                return read
            }

            override fun close() {
                binding.dispose()
                super.close()
            }
        }.buffer()
    }

    override fun contentType(): MediaType? = delegate.contentType()

    override fun contentLength(): Long = length

    override fun source(): BufferedSource = source
}

/** Komu: the call's owner was cancelled (a stopped update): an interceptor's way to say so. */
class CallOwnerCancelledException(
    cause: Throwable,
) : IOException("Canceled", cause)

/**
 * Komu: [runBlocking] whose coroutine is cancelled with the current call
 * owner (if any), for an interceptor that waits on the caller's thread for
 * suspend work of its own (a Cloudflare solver request, for one). A failure
 * inside does not reach the owner. When the owner cancels it, it throws
 * [CallOwnerCancelledException], an IOException, as interceptors must.
 */
fun <T> runBlockingWithCallOwner(block: suspend CoroutineScope.() -> T): T {
    val owner = callOwner.get() ?: return runBlocking(block = block)
    val link = SupervisorJob(owner)
    try {
        return runBlocking(link, block)
    } catch (e: CancellationException) {
        if (owner.isCancelled) throw CallOwnerCancelledException(e)
        throw e
    } finally {
        link.complete()
    }
}

/**
 * Komu: a context whose calls belong to no owner, for a section that must
 * run to its end even when its job is cancelled (with `NonCancellable`): a
 * call made there is not cancelled with the job.
 */
fun withoutCallOwner(): CoroutineContext = callOwner.asContextElement(null)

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
