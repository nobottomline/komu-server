package suwayomi.tachidesk.manga.impl.util

import org.bouncycastle.jce.provider.BouncyCastleProvider
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.nio.file.Path
import java.security.Security
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.crypto.Cipher
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ExtensionCryptoProviderTest {
    @AfterEach
    fun tearDown() {
        ExtensionCryptoProvider.resetForTesting()
    }

    @Test
    fun `lazy registration installs BouncyCastle on demand and is idempotent`() {
        ExtensionCryptoProvider.resetForTesting()
        assertNull(Security.getProvider(BouncyCastleProvider.PROVIDER_NAME))
        assertFalse(ExtensionCryptoProvider.isInstalled())

        ExtensionCryptoProvider.ensureInstalled()
        assertNotNull(Security.getProvider(BouncyCastleProvider.PROVIDER_NAME))
        assertTrue(ExtensionCryptoProvider.isInstalled())
        assertNotNull(Cipher.getInstance("AES/CBC/PKCS7Padding", BouncyCastleProvider.PROVIDER_NAME))

        // Idempotent second call keeps a single provider registered.
        val countBefore = Security.getProviders().count { it.name == BouncyCastleProvider.PROVIDER_NAME }
        ExtensionCryptoProvider.ensureInstalled()
        val countAfter = Security.getProviders().count { it.name == BouncyCastleProvider.PROVIDER_NAME }
        assertTrue(countBefore == 1 && countAfter == 1)
    }

    @Test
    fun `concurrent callers wait until BouncyCastle is fully registered`() {
        ExtensionCryptoProvider.resetForTesting()
        val threads = 16
        val ready = CountDownLatch(threads)
        val go = CountDownLatch(1)
        val done = CountDownLatch(threads)
        val failures = CopyOnWriteArrayList<Throwable>()
        val pool = Executors.newFixedThreadPool(threads)
        try {
            repeat(threads) {
                pool.execute {
                    ready.countDown()
                    go.await(5, TimeUnit.SECONDS)
                    try {
                        ExtensionCryptoProvider.ensureInstalled()
                        Cipher.getInstance("AES/CBC/PKCS7Padding", BouncyCastleProvider.PROVIDER_NAME)
                    } catch (t: Throwable) {
                        failures.add(t)
                    } finally {
                        done.countDown()
                    }
                }
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS))
            go.countDown()
            assertTrue(done.await(15, TimeUnit.SECONDS))
            assertTrue(failures.isEmpty(), "Concurrent ensureInstalled failures: $failures")
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `loadExtensionSources ensures BouncyCastle is installed before loading classes`() {
        ExtensionCryptoProvider.resetForTesting()
        assertNull(Security.getProvider(BouncyCastleProvider.PROVIDER_NAME))

        assertFailsWith<Exception> {
            PackageTools.loadExtensionSources(Path.of("/nonexistent/test-extension.jar"), "com.example.MissingSource")
        }

        assertNotNull(Security.getProvider(BouncyCastleProvider.PROVIDER_NAME))
        assertNotNull(Cipher.getInstance("AES/CBC/PKCS7Padding", BouncyCastleProvider.PROVIDER_NAME))
    }
}
