package suwayomi.tachidesk.server

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import android.os.Looper
import app.komu.library.LibraryCommitGate
import ch.qos.logback.classic.Level
import com.typesafe.config.ConfigRenderOptions
import dorkbox.updates.Updates
import eu.kanade.tachiyomi.App
import eu.kanade.tachiyomi.createAppModule
import eu.kanade.tachiyomi.network.NetworkHelper
import eu.kanade.tachiyomi.source.local.LocalSource
import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.json.JavalinJackson3
import io.javalin.json.JsonMapper
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.cef.network.CefCookieManager
import org.koin.core.context.startKoin
import org.koin.core.module.Module
import org.koin.dsl.module
import suwayomi.tachidesk.global.impl.KcefWebView.Companion.toCefCookie
import suwayomi.tachidesk.global.impl.sync.SyncManager
import suwayomi.tachidesk.graphql.types.DatabaseType
import suwayomi.tachidesk.i18n.LocalizationHelper
import suwayomi.tachidesk.manga.impl.backup.proto.ProtoBackupExport
import suwayomi.tachidesk.manga.impl.download.DownloadManager
import suwayomi.tachidesk.manga.impl.extension.Extension
import suwayomi.tachidesk.manga.impl.extension.ExtensionInstallArtifactPolicy
import suwayomi.tachidesk.manga.impl.extension.ExtensionStoreService
import suwayomi.tachidesk.manga.impl.extension.NativeArtifactRuntimeProbe
import suwayomi.tachidesk.manga.impl.extension.NativeArtifactTransportDiagnostic
import suwayomi.tachidesk.manga.impl.update.IUpdater
import suwayomi.tachidesk.manga.impl.update.Updater
import suwayomi.tachidesk.manga.impl.util.lang.renameTo
import suwayomi.tachidesk.server.database.databaseUp
import suwayomi.tachidesk.server.generated.BuildConfig
import suwayomi.tachidesk.server.settings.SettingsRegistry
import suwayomi.tachidesk.server.util.AppMutex.handleAppMutex
import suwayomi.tachidesk.server.util.CEFManager
import suwayomi.tachidesk.server.util.ConfigTypeRegistration
import suwayomi.tachidesk.server.util.ExitCode
import suwayomi.tachidesk.server.util.SystemTray
import suwayomi.tachidesk.server.util.shutdownApp
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get
import xyz.nulldev.androidcompat.AndroidCompat
import xyz.nulldev.androidcompat.AndroidCompatInitializer
import xyz.nulldev.androidcompat.androidCompatModule
import xyz.nulldev.androidcompat.webkit.CefHelper
import xyz.nulldev.androidcompat.webkit.KcefWebViewProvider
import xyz.nulldev.ts.config.ApplicationRootDir
import xyz.nulldev.ts.config.BASE_LOGGER_NAME
import xyz.nulldev.ts.config.GlobalConfigManager
import xyz.nulldev.ts.config.UserConfigFile
import xyz.nulldev.ts.config.configManagerModule
import xyz.nulldev.ts.config.initLoggerConfig
import xyz.nulldev.ts.config.setLogLevelFor
import xyz.nulldev.ts.config.updateFileAppender
import java.io.File
import java.io.InputStream
import java.net.Authenticator
import java.net.PasswordAuthentication
import java.nio.file.Path
import java.nio.file.Paths
import java.util.Locale

private val logger = KotlinLogging.logger {}

class ApplicationDirs(
    val dataRoot: String = ApplicationRootDir,
    val tempRoot: String = "${System.getProperty("java.io.tmpdir")}/Tachidesk",
) {
    val extensionsRoot = "$dataRoot/extensions"
    val downloadsRoot
        get() = serverConfig.downloadsPath.value.ifBlank { "$dataRoot/downloads" }
    val localMangaRoot
        get() = serverConfig.localSourcePath.value.ifBlank { "$dataRoot/local" }
    val webUIRoot = "$dataRoot/webUI"
    val webUIServe = "$tempRoot/webUI-serve"
    val automatedBackupRoot
        get() = serverConfig.backupPath.value.ifBlank { "$dataRoot/backups" }

    val tempThumbnailCacheRoot = "$tempRoot/thumbnails"
    val tempMangaCacheRoot = "$tempRoot/manga-cache"

    val thumbnailDownloadsRoot
        get() = "$downloadsRoot/thumbnails"
    val mangaDownloadsRoot
        get() = "$downloadsRoot/mangas"

    val cacheDir = "$dataRoot/cache"
}

@Suppress("DEPRECATION")
class LooperThread : Thread() {
    override fun run() {
        logger.info { "Starting Android Main Loop" }
        Looper.prepareMainLooper()
        Looper.loop()
    }
}

data class ProxySettings(
    val proxyEnabled: Boolean,
    val socksProxyVersion: Int,
    val proxyHost: String,
    val proxyPort: String,
    val proxyUsername: String,
    val proxyPassword: String,
)

data class DatabaseSettings(
    val databaseType: DatabaseType,
    val databaseUrl: String,
    val databaseUsername: String,
    val databasePassword: String,
    val useHikariConnectionPool: Boolean,
)

val androidCompat by lazy { AndroidCompat() }

fun setupLogLevelUpdating(
    configFlow: MutableStateFlow<Boolean>,
    loggerNames: List<String>,
    defaultLevel: Level = Level.INFO,
) {
    serverConfig.subscribeTo(
        configFlow,
        { debugLogsEnabled ->
            loggerNames.forEach { loggerName ->
                setLogLevelFor(loggerName, if (debugLogsEnabled) Level.DEBUG else defaultLevel)
            }
        },
        ignoreInitialValue = false,
    )
}

fun serverModule(applicationDirs: ApplicationDirs): Module =
    module {
        single { applicationDirs }
        single<IUpdater> { Updater() }
        single<JsonMapper> { JavalinJackson3() }
    }

/**
 * Komu (review 5): creates `server.conf` from [reference] only when it is
 * absent (`ENOENT`), exclusively; otherwise [update] migrates it, which
 * replaces it atomically. Any other error reading its attributes throws
 * before anything is written (it used to read as "absent" through
 * `File.exists()` and the file was truncated).
 */
internal fun prepareServerConfFile(
    file: Path,
    reference: () -> InputStream,
    update: () -> Unit,
    attributes: UserConfigFile.Attributes = UserConfigFile.systemAttributes,
) {
    if (!UserConfigFile.createIfAbsent(file, reference, attributes)) update()
}

fun applicationSetup() {
    applicationSetup(StartupPhaseTimer())
}

@OptIn(DelicateCoroutinesApi::class)
internal fun applicationSetup(startupTimer: StartupPhaseTimer) {
    val applicationDirs =
        startupTimer.measure("config") {
            Thread.setDefaultUncaughtExceptionHandler { _, throwable ->
                KotlinLogging.logger {}.error(throwable) { "unhandled exception" }
            }

            val mainLoop = LooperThread()
            mainLoop.start()

            // register Tachidesk's config which is dubbed "ServerConfig"
            ConfigTypeRegistration.registerCustomTypes()
            GlobalConfigManager.registerModule(
                ServerConfig.register { GlobalConfigManager.config },
            )

            // Application dirs
            val dirs = ApplicationDirs()

            initLoggerConfig(
                dirs.dataRoot,
                serverConfig.maxLogFiles.value,
                serverConfig.maxLogFileSize.value,
                serverConfig.maxLogFolderSize.value,
            )

            serverConfig.subscribeTo(
                combine(
                    serverConfig.maxLogFiles,
                    serverConfig.maxLogFileSize,
                    serverConfig.maxLogFolderSize,
                ) { maxLogFiles, maxLogFileSize, maxLogFolderSize ->
                    Triple(maxLogFiles, maxLogFileSize, maxLogFolderSize)
                }.distinctUntilChanged(),
                { (maxLogFiles, maxLogFileSize, maxLogFolderSize) ->
                    logger.debug {
                        "updateFileAppender: maxLogFiles= $maxLogFiles, maxLogFileSize= $maxLogFileSize, maxLogFolderSize= $maxLogFolderSize"
                    }
                    updateFileAppender(maxLogFiles, maxLogFileSize, maxLogFolderSize)
                },
            )

            setupLogLevelUpdating(serverConfig.debugLogsEnabled, listOf(BASE_LOGGER_NAME))

            logger.info { "Running Suwayomi-Server ${BuildConfig.VERSION}" }

            if (ExtensionInstallArtifactPolicy.publishedDirectJarEnabled()) {
                logger.warn { "Authenticated published direct-JAR installation is explicitly enabled" }
            }

            if (EmbeddedRuntimePlatform.isIOS()) {
                val nativeArtifactStatus = NativeArtifactRuntimeProbe.probe()
                if (nativeArtifactStatus.available) {
                    logger.info {
                        "Native extension artifact transport is available: " +
                            "abi=${nativeArtifactStatus.actualAbiVersion}, " +
                            "temporaryRootVerified=${nativeArtifactStatus.temporaryRootVerified}"
                    }
                } else {
                    logger.warn {
                        "Native extension artifact transport is unavailable: " +
                            "expectedAbi=${nativeArtifactStatus.expectedAbiVersion}, " +
                            "actualAbi=${nativeArtifactStatus.actualAbiVersion}, " +
                            "temporaryRootVerified=${nativeArtifactStatus.temporaryRootVerified}, " +
                            "failureType=${nativeArtifactStatus.failureType}"
                    }
                }
                runNativeArtifactDiagnosticIfConfigured()
            }

            logger.debug {
                "Loaded config:\n" +
                    GlobalConfigManager
                        .getRedactedConfig(
                            SettingsRegistry
                                .getAll()
                                .filter { !it.value.privacySafe }
                                .keys
                                .toList(),
                        ).root()
                        .render(ConfigRenderOptions.concise().setFormatted(true))
            }

            logger.debug { "Data Root directory is set to: ${dirs.dataRoot}" }

            // Migrate Directories from old versions
            File("$ApplicationRootDir/manga-thumbnails").renameTo(dirs.tempThumbnailCacheRoot)
            File("$ApplicationRootDir/manga-local").renameTo(dirs.localMangaRoot)
            File("$ApplicationRootDir/anime-thumbnails").delete()

            // make dirs we need
            listOf(
                dirs.dataRoot,
                dirs.extensionsRoot,
                dirs.extensionsRoot + "/icon",
                dirs.tempThumbnailCacheRoot,
                dirs.downloadsRoot,
                dirs.localMangaRoot,
            ).forEach { File(it).mkdirs() }

            // Komu (ADR-0084 Review 5): staged cover files a killed process left behind.
            app.komu.covers.CoverStaging.sweepAtStartup(
                listOf(File(dirs.tempThumbnailCacheRoot), File(dirs.thumbnailDownloadsRoot)),
            )

            dirs
        }

    // initialize Koin modules
    val app =
        startupTimer.measure("koin") {
            val instance = App()
            startKoin {
                modules(
                    createAppModule(instance),
                    androidCompatModule(),
                    configManagerModule(),
                    serverModule(applicationDirs),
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
                    },
                )
            }

            // Make sure only one instance of the app is running
            handleAppMutex()
            instance
        }

    startupTimer.measure("androidCompat") {
        // Load Android compatibility dependencies
        AndroidCompatInitializer().init()
        // start app
        androidCompat.startApp(app)

        // Initialize NetworkHelper early
        Injekt
            .get<NetworkHelper>()
            .userAgentFlow
            .onEach { System.setProperty("http.agent", it) }
            .launchIn(GlobalScope)
    }

    startupTimer.measure("conf") {
        // create or update conf file if doesn't exist
        try {
            prepareServerConfFile(
                file = Paths.get(applicationDirs.dataRoot, "server.conf"),
                reference = { JavalinSetup::class.java.getResourceAsStream("/server-reference.conf")!! },
                update = {
                    // make sure the user config file is up-to-date
                    GlobalConfigManager.updateUserConfig {
                        try {
                            migrateConfig(this, it)
                        } catch (e: Throwable) {
                            logger.error(e) { "Failed to migrate config" }
                            shutdownApp(ExitCode.ConfigMigrationFailure)
                            throw e
                        }
                    }
                },
            )
        } catch (e: Exception) {
            logger.error(e) { "Exception while creating initial server.conf" }
            shutdownApp(ExitCode.SetupConfFileFailed)
        }

        // copy local source icon
        try {
            val localSourceIconFile = File("${applicationDirs.extensionsRoot}/icon/localSource.png")
            if (!localSourceIconFile.exists()) {
                JavalinSetup::class.java.getResourceAsStream("/icon/localSource.png").use { input ->
                    localSourceIconFile.outputStream().use { output -> input.copyTo(output) }
                }
            }
        } catch (e: Exception) {
            logger.error(e) { "Exception while copying Local source's icon" }
            shutdownApp(ExitCode.LocalSourceIconCopyFailure)
        }

        // fixes #119 , ref:
        // https://github.com/Suwayomi/Suwayomi-Server/issues/119#issuecomment-894681292 , source Id
        // calculation depends on String.lowercase()
        Locale.setDefault(Locale.ENGLISH)

        // LocalizationHelper initializes lazily on first locale lookup.
        LocalizationHelper.initialize()
    }

    val dbOrRecoveryMutated =
        startupTimer.measure("db") {
            val migrationsMutated =
                runBlocking {
                    runMigrations(applicationDirs) {
                        databaseUp()
                    }
                }
            val recoveryMutated = recoverExtensionActivations()
            migrationsMutated || recoveryMutated
        }

    val localSourceMutated =
        startupTimer.measure("localSource") {
            try {
                LocalSource.register()
            } catch (e: Exception) {
                logger.error(e) { "Failed to setup LocalSource" }
                shutdownApp(ExitCode.LocalSourceSetupFailure)
                true
            }
        }

    // Komu: the migrated library is durable; the iOS host may commit it.
    startupTimer.measure("checkpoint") {
        try {
            LibraryCommitGate.publishPrepared(didMutate = dbOrRecoveryMutated || localSourceMutated)
        } catch (e: Throwable) {
            logger.error(e) { "Could not make the migrated library durable" }
            shutdownApp(ExitCode.LibraryCommitFailure)
        }
    }

    serverConfig.subscribeTo(
        combine<Any, DatabaseSettings>(
            serverConfig.databaseType,
            serverConfig.databaseUrl,
            serverConfig.databaseUsername,
            serverConfig.databasePassword,
            serverConfig.useHikariConnectionPool,
        ) { vargs ->
            DatabaseSettings(
                vargs[0] as DatabaseType,
                vargs[1] as String,
                vargs[2] as String,
                vargs[3] as String,
                vargs[4] as Boolean,
            )
        }.distinctUntilChanged(),
        { (databaseType, databaseUrl, _databaseUsername, _databasePassword, hikariCp) ->
            logger.info {
                "Database changed - type=$databaseType url=$databaseUrl, username=[REDACTED], password=[REDACTED], hikaricp=$hikariCp"
            }
            databaseUp()
            recoverExtensionActivations()

            LocalSource.register()
        },
        ignoreInitialValue = true,
    )

    // create system tray
    Updates.ENABLE = false
    serverConfig.subscribeTo(
        serverConfig.systemTrayEnabled,
        { systemTrayEnabled ->
            try {
                if (systemTrayEnabled) {
                    SystemTray.create()
                } else {
                    SystemTray.remove()
                }
            } catch (e: Throwable) {
                // cover both java.lang.Exception and java.lang.Error
                logger.error(e) { "Failed to create/remove SystemTray due to" }
            }
        },
        ignoreInitialValue = false,
    )

    setLogLevelFor("org.eclipse.jetty", Level.OFF)
    setLogLevelFor("com.zaxxer.hikari", Level.WARN)

    // socks proxy settings
    serverConfig.subscribeTo(
        combine<Any, ProxySettings>(
            serverConfig.socksProxyEnabled,
            serverConfig.socksProxyVersion,
            serverConfig.socksProxyHost,
            serverConfig.socksProxyPort,
            serverConfig.socksProxyUsername,
            serverConfig.socksProxyPassword,
        ) { vargs ->
            ProxySettings(
                vargs[0] as Boolean,
                vargs[1] as Int,
                vargs[2] as String,
                vargs[3] as String,
                vargs[4] as String,
                vargs[5] as String,
            )
        }.distinctUntilChanged(),
        { (proxyEnabled, proxyVersion, proxyHost, proxyPort, proxyUsername, proxyPassword) ->
            logger.info {
                "Socks Proxy changed - enabled=$proxyEnabled address=$proxyHost:$proxyPort , username=[REDACTED], password=[REDACTED]"
            }
            if (proxyEnabled) {
                System.setProperty("socksProxyHost", proxyHost)
                System.setProperty("socksProxyPort", proxyPort)
                System.setProperty("socksProxyVersion", proxyVersion.toString())

                Authenticator.setDefault(
                    object : Authenticator() {
                        override fun getPasswordAuthentication(): PasswordAuthentication? {
                            if (requestingProtocol.startsWith("SOCKS", ignoreCase = true)) {
                                return PasswordAuthentication(
                                    proxyUsername,
                                    proxyPassword.toCharArray(),
                                )
                            }

                            return null
                        }
                    },
                )
            } else {
                System.clearProperty("socksProxyHost")
                System.clearProperty("socksProxyPort")
                System.clearProperty("socksProxyVersion")

                Authenticator.setDefault(null)
            }
        },
        ignoreInitialValue = false,
    )

    // BouncyCastleProvider is registered lazily in ExtensionCryptoProvider on first extension load.

    // Komu: background work that changes shared data (backups and their
    // purge, downloads) or must not run on a library the host may still
    // discard starts once the iOS host committed the library (immediately on
    // desktop).
    LibraryCommitGate.afterCommit("background-tasks") {
        // start automated global updates
        val updater = Injekt.get<IUpdater>()
        (updater as Updater).scheduleUpdateTask()

        // start automated backups
        ProtoBackupExport.scheduleAutomatedBackupTask()

        // start DownloadManager and restore + resume downloads
        DownloadManager.restoreAndResumeDownloads()

        SyncManager.scheduleSyncTask()
    }

    // CEF requires desktop AWT/JAWT and native JCEF libraries, which the iOS host
    // cannot load. There, CEF never starts: mark it failed so any KCEF path (the
    // browser WebView endpoints) fails at once instead of waiting for it forever.
    // Extension WebViews on iOS use AndroidCompat's iOS provider factory.
    if (EmbeddedRuntimePlatform.supportsCEF()) {
        GlobalScope.launch {
            CEFManager.init()
        }
    } else {
        CefHelper.cefApp.value = Result.failure(CefHelper.CefException("CEF is not available on this platform"))
    }

    serverConfig.subscribeTo(
        serverConfig.extensionStores,
        { _ ->
            ExtensionStoreService.syncPrefsToDb()
        },
        ignoreInitialValue = false,
    )
}

private fun runNativeArtifactDiagnosticIfConfigured() {
    val configuration =
        runCatching { NativeArtifactTransportDiagnostic.configurationFromEnvironment() }
            .getOrElse { failure ->
                logger.error {
                    "Native artifact transport diagnostic configuration was rejected: " +
                        "failureType=${failure::class.simpleName}"
                }
                return
            } ?: return

    logger.warn { "Native artifact transport diagnostic is explicitly enabled; install and activation remain disabled" }
    runCatching { runBlocking { NativeArtifactTransportDiagnostic.run(configuration) } }
        .onSuccess { evidence ->
            logger.info {
                "Native artifact transport diagnostic passed: " +
                    "finalHost=${evidence.finalHost}, " +
                    "size=${evidence.size}, " +
                    "sha256=${evidence.sha256}, " +
                    "residentStart=${evidence.residentBytesAtStart}, " +
                    "residentPeak=${evidence.peakResidentBytes}, " +
                    "residentEnd=${evidence.residentBytesAtEnd}, " +
                    "residentPeakDelta=${evidence.peakResidentDeltaBytes}, " +
                    "cancellationErrorCode=${evidence.cancellationErrorCode}, " +
                    "stagingCleanupVerified=${evidence.stagingCleanupVerified}, " +
                    "nativeCleanupVerified=${evidence.nativeCleanupVerified}"
            }
        }.onFailure { failure ->
            logger.error {
                "Native artifact transport diagnostic failed: failureType=${failure::class.simpleName}"
            }
        }
}

private fun recoverExtensionActivations(): Boolean =
    try {
        val result = Extension.recoverPendingActivations()
        if (result.didMutate) {
            logger.info {
                "Recovered extension activations: " +
                    "rolledBack=${result.report.rolledBack}, " +
                    "finalized=${result.report.finalized}, " +
                    "staleMarkersDeleted=${result.staleMarkersDeleted}"
            }
        }
        result.didMutate
    } catch (error: Throwable) {
        logger.error(error) { "Extension activation recovery failed; refusing to load extension code" }
        shutdownApp(ExitCode.ExtensionActivationRecoveryFailure)
        true
    }
