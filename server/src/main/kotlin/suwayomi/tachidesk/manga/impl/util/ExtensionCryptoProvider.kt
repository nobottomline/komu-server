package suwayomi.tachidesk.manga.impl.util

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import org.bouncycastle.jce.provider.BouncyCastleProvider
import java.security.Security

/**
 * Komu: registers [BouncyCastleProvider] lazily on first extension load
 * instead of unconditionally during server startup.
 *
 * The server itself does not invoke BouncyCastle; only extensions such as
 * `zh.copymanga` request `AES/CBC/PKCS7Padding` from `"BC"`. Concurrent callers
 * synchronize until registration completes so no extension sees a half-installed
 * provider.
 */
object ExtensionCryptoProvider {
    private val lock = Any()

    @Volatile
    private var installed: Boolean = false

    fun ensureInstalled() {
        if (installed && Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) != null) {
            return
        }
        synchronized(lock) {
            if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
                Security.addProvider(BouncyCastleProvider())
            }
            installed = true
        }
    }

    internal fun isInstalled(): Boolean = installed && Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) != null

    internal fun resetForTesting() {
        synchronized(lock) {
            Security.removeProvider(BouncyCastleProvider.PROVIDER_NAME)
            installed = false
        }
    }
}
