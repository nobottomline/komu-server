/*
 * Copyright (C) Contributors to the Komu project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */
package suwayomi.tachidesk.server.util

import eu.kanade.tachiyomi.network.NetworkHelper
import io.github.oshai.kotlinlogging.KotlinLogging
import org.cef.network.CefCookieManager
import org.koin.core.module.Module
import org.koin.dsl.module
import suwayomi.tachidesk.global.impl.KcefWebView.Companion.toCefCookie
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import xyz.nulldev.androidcompat.webkit.CefHelper
import xyz.nulldev.androidcompat.webkit.KcefWebViewProvider

/**
 * Isolates all JCEF/KCEF bytecode references from [suwayomi.tachidesk.server.ServerSetupKt]
 * so embedded builds that omit desktop `jcef` never load `org.cef.*` classes.
 */
internal object KcefRuntimeSupport {
    fun koinModule(): Module =
        module {
            single<KcefWebViewProvider.InitBrowserHandler> {
                object : KcefWebViewProvider.InitBrowserHandler {
                    override fun init(provider: KcefWebViewProvider) {
                        val networkHelper = Injekt.get<NetworkHelper>()
                        val logger = KotlinLogging.logger {}
                        logger.info { "Start loading cookies" }
                        CefCookieManager.getGlobalManager().apply {
                            val cookies = networkHelper.cookieStore.getStoredCookies()
                            for (cookie in cookies) {
                                try {
                                    if (!setCookie(
                                            "https://" + cookie.domain,
                                            cookie.toCefCookie(),
                                        )
                                    ) {
                                        throw Exception()
                                    }
                                } catch (e: Exception) {
                                    logger.warn(e) { "Loading cookie ${cookie.name} failed" }
                                }
                            }
                        }
                    }
                }
            }
        }

    fun startAsync() {
        CEFManager.init()
    }

    fun markUnavailable() {
        CefHelper.cefApp.value = Result.failure(CefHelper.CefException("CEF is not available on this platform"))
    }
}
