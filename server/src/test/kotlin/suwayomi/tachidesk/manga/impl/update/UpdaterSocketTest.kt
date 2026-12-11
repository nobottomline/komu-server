package suwayomi.tachidesk.manga.impl.update

import io.javalin.websocket.WsContext
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import suwayomi.tachidesk.test.ApplicationTest
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.assertTrue

/** Komu: the shared status subscription follows its clients, whatever order they come and go in. */
class UpdaterSocketTest : ApplicationTest() {
    private fun client(id: String): Pair<WsContext, MutableList<Any?>> {
        val sent = CopyOnWriteArrayList<Any?>()
        val ctx = mockk<WsContext>(relaxed = true)
        every { ctx.sessionId() } returns id
        every { ctx.send(any<Any>()) } answers { sent.add(firstArg()) }
        return ctx to sent
    }

    private fun waitFor(condition: () -> Boolean) {
        val deadline = System.currentTimeMillis() + 10_000
        while (!condition()) {
            check(System.currentTimeMillis() < deadline) { "timed out" }
            Thread.sleep(10)
        }
    }

    @Test
    fun `a client that replaces the last one keeps receiving statuses`() {
        val updater = Injekt.get<IUpdater>() as Updater
        repeat(50) { round ->
            val (old, _) = client("old-$round")
            val (new, received) = client("new-$round")
            UpdaterSocket.addClient(old)
            // The last client leaves while another arrives.
            val leaving = Thread { UpdaterSocket.removeClient(old) }.also { it.start() }
            UpdaterSocket.addClient(new)
            leaving.join()

            val before = received.size
            val latest = updater.statusDeprecated.value.sequence
            runBlocking { updater.updateStatus(immediate = true) }
            waitFor { received.drop(before).any { (it as? UpdateStatus)?.sequence?.let { s -> s > latest } == true } }
            UpdaterSocket.removeClient(new)
        }
        assertTrue(true)
    }
}
