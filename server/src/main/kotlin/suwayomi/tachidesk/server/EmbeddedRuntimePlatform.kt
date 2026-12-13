package suwayomi.tachidesk.server

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

/** Immutable host marker and optional desktop runtime probes. */
internal object EmbeddedRuntimePlatform {
    fun isIOS(platform: String? = System.getProperty(PLATFORM_PROPERTY)): Boolean = platform == IOS_PLATFORM

    fun supportsClasspathScanning(platform: String? = System.getProperty(PLATFORM_PROPERTY)): Boolean = !isIOS(platform)

    fun isCefRuntimePresent(): Boolean = hasClass("org.cef.CefApp")

    fun supportsCEF(
        platform: String? = System.getProperty(PLATFORM_PROPERTY),
        cefPresent: Boolean = isCefRuntimePresent(),
    ): Boolean = !isIOS(platform) && cefPresent

    fun supportsSystemTray(
        platform: String? = System.getProperty(PLATFORM_PROPERTY),
        trayPresent: Boolean = hasClass("dorkbox.systemTray.SystemTray"),
    ): Boolean = !isIOS(platform) && trayPresent

    fun supportsPostgreSQL(
        platform: String? = System.getProperty(PLATFORM_PROPERTY),
        driverPresent: Boolean = hasClass("org.postgresql.Driver"),
    ): Boolean = !isIOS(platform) && driverPresent

    private fun hasClass(name: String): Boolean =
        runCatching {
            Class.forName(name, false, EmbeddedRuntimePlatform::class.java.classLoader)
        }.isSuccess

    private const val PLATFORM_PROPERTY = "komu.platform"
    private const val IOS_PLATFORM = "ios"
}
