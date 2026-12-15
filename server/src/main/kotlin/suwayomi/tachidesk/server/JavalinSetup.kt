package suwayomi.tachidesk.server

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import app.komu.covers.KomuCoverController
import app.komu.network.controller.KomuRepoController
import app.komu.security.EmbeddedCapabilityHandler
import app.komu.security.EmbeddedSessionCapability
import app.komu.sources.KomuSourcesController
import gg.jte.ContentType
import gg.jte.TemplateEngine
import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.Javalin
import io.javalin.apibuilder.ApiBuilder.after
import io.javalin.apibuilder.ApiBuilder.path
import io.javalin.config.RoutesConfig
import io.javalin.http.Context
import io.javalin.http.HandlerType
import io.javalin.http.HttpStatus
import io.javalin.http.NotFoundResponse
import io.javalin.http.RedirectResponse
import io.javalin.http.UnauthorizedResponse
import io.javalin.json.JavalinJackson3
import io.javalin.rendering.FileRenderer
import io.javalin.rendering.template.JavalinJte
import io.javalin.websocket.WsContext
import jakarta.servlet.ServletException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.future.future
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import org.eclipse.jetty.http.HttpException
import org.eclipse.jetty.server.ServerConnector
import suwayomi.tachidesk.global.GlobalAPI
import suwayomi.tachidesk.graphql.GraphQL
import suwayomi.tachidesk.graphql.types.AuthMode
import suwayomi.tachidesk.i18n.LocalizationHelper
import suwayomi.tachidesk.manga.MangaAPI
import suwayomi.tachidesk.opds.OpdsAPI
import suwayomi.tachidesk.server.user.ForbiddenException
import suwayomi.tachidesk.server.user.UnauthorizedException
import suwayomi.tachidesk.server.user.UserType
import suwayomi.tachidesk.server.user.getUserFromContext
import suwayomi.tachidesk.server.user.getUserFromWsContext
import suwayomi.tachidesk.server.util.Browser
import suwayomi.tachidesk.server.util.ServerSubpath
import suwayomi.tachidesk.server.util.WebInterfaceManager
import java.io.IOException
import java.net.Inet4Address
import java.net.NetworkInterface
import java.net.URI
import java.net.URLEncoder
import java.util.Locale
import java.util.concurrent.CompletableFuture
import kotlin.concurrent.thread
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.seconds

object JavalinSetup {
    private val logger = KotlinLogging.logger {}

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    /** Listener retained for the native iOS background/foreground bridge. */
    @Volatile
    private var serverConnector: ServerConnector? = null

    fun <T> future(block: suspend CoroutineScope.() -> T): CompletableFuture<T> = scope.future(block = block)

    internal fun shouldSkipEagerWebUISetup(
        isIOS: Boolean = EmbeddedRuntimePlatform.isIOS(),
        webUIEnabled: Boolean = serverConfig.webUIEnabled.value,
    ): Boolean = isIOS && !webUIEnabled

    internal class LazyJteFileRenderer(
        private val createDelegate: () -> FileRenderer = {
            JavalinJte(TemplateEngine.createPrecompiled(ContentType.Html))
        },
    ) : FileRenderer {
        private val delegate: FileRenderer by lazy(createDelegate)

        override fun render(
            filePath: String,
            model: Map<String, Any?>,
            context: Context,
        ): String = delegate.render(filePath, model, context)
    }

    fun javalinSetup() {
        val skipEagerWebUI = shouldSkipEagerWebUISetup()
        val app =
            Javalin.start { config ->
                if (skipEagerWebUI) {
                    config.fileRenderer(LazyJteFileRenderer())
                } else {
                    val templateEngine = TemplateEngine.createPrecompiled(ContentType.Html)
                    config.fileRenderer(JavalinJte(templateEngine))
                }

                config.jsonMapper(JavalinJackson3())

                if (!skipEagerWebUI) {
                    WebInterfaceManager.setup(config)
                }

                // config.registerPlugin(OpenApiPlugin(getOpenApiOptions()))

                var connectorAdded = false
                config.jetty.modifyServer { server ->
                    if (EmbeddedSessionCapability.isRequired) {
                        EmbeddedSessionCapability.requireInstalled()
                        EmbeddedCapabilityHandler.installAsServerRoot(
                            server,
                            EmbeddedSessionCapability::isAuthorized,
                        )
                    }
                    if (!connectorAdded) {
                        val connector =
                            ServerConnector(server).apply {
                                host = serverConfig.ip.value
                                port = serverConfig.port.value
                            }
                        server.addConnector(connector)
                        serverConnector = connector

                        serverConfig.subscribeTo(
                            combine(
                                serverConfig.ip,
                                serverConfig.port,
                            ) { ip, port -> Pair(ip, port) },
                            { (newIp, newPort) ->
                                val oldIp = connector.host
                                val oldPort = connector.port

                                connector.host = newIp
                                connector.port = newPort
                                connector.stop()
                                connector.start()

                                logger.info { "Server ip and/or port changed from $oldIp:$oldPort to $newIp:$newPort " }
                            },
                        )
                        connectorAdded = true
                    }
                }

                if (!EmbeddedSessionCapability.isRequired) {
                    config.bundledPlugins.enableCors { cors ->
                        cors.addRule {
                            it.allowCredentials = true
                            it.reflectClientOrigin = true
                        }
                    }
                }

                config.routes.defineCore()
                config.routes.apiBuilder {
                    path(ServerSubpath.maybeAddAsPrefix("api/")) {
                        path("v1/") {
                            GlobalAPI.defineEndpoints()
                            MangaAPI.defineEndpoints()
                            KomuRepoController.register()
                            KomuCoverController.register()
                            KomuSourcesController.register()
                        }

                        OpdsAPI.defineEndpoints()
                        // Expedia GraphQL discovers schema classes through classpath scanning.
                        // OpenJ9's embedded fat-JAR BuiltinClassLoader does not expose those
                        // entries to the scanner, so initializing GraphQL would abort startup.
                        // Desktop retains the complete upstream GraphQL surface.
                        if (EmbeddedRuntimePlatform.supportsClasspathScanning()) {
                            GraphQL.defineEndpoints()
                        }

                        after { ctx ->
                            // If not matched, the request was for an invalid endpoint
                            // Return a 404 instead of redirecting to the UI for usability
                            if (ctx.endpoints().lastHttpEndpoint()?.path == "*") {
                                throw NotFoundResponse()
                            }
                        }
                    }
                }

                config.events.serverStarted {
                    val addresses =
                        try {
                            when (serverConfig.ip.value) {
                                "0.0.0.0" -> listOf("127.0.0.1") + getIPv4Addresses()
                                else -> listOf("127.0.0.1", serverConfig.ip.value)
                            }
                        } catch (e: Exception) {
                            logger.warn(e) { "Error getting IPv4 addresses" }
                            listOf("127.0.0.1")
                        }

                    logger.info {
                        val port = serverConfig.port.value
                        buildString {
                            appendLine("Server is available at:")

                            addresses
                                .distinct()
                                .forEach { address ->
                                    appendLine("  http://$address:$port")
                                }
                        }.trimEnd()
                    }
                    if (!skipEagerWebUI && serverConfig.initialOpenInBrowserEnabled.value) {
                        scope.launch {
                            withTimeoutOrNull(10.seconds) {
                                WebInterfaceManager.isSetupComplete.first { it }
                            }
                            Browser.openInBrowser()
                        }
                    }
                }
            }

        // when JVM is prompted to shutdown, stop javalin gracefully
        Runtime.getRuntime().addShutdownHook(
            thread(start = false) {
                app.stop()
            },
        )
    }

    /** Stops the listener without tearing down the JVM, routes, or database. */
    @Synchronized
    fun javalinStopSocket() {
        val connector = serverConnector ?: return
        try {
            if (!connector.isStopped) {
                connector.stop()
                logger.info { "javalinStopSocket: connector stopped" }
            }
        } catch (error: Throwable) {
            logger.error(error) { "javalinStopSocket failed" }
        }
    }

    /** Restarts the retained listener after the iOS app returns to foreground. */
    @Synchronized
    fun javalinStartSocket() {
        val connector = serverConnector ?: return
        try {
            if (!connector.isStarted) {
                connector.start()
                logger.info { "javalinStartSocket: connector started" }
            }
        } catch (error: Throwable) {
            logger.error(error) { "javalinStartSocket failed" }
        }
    }

    fun RoutesConfig.defineCore() {
        val loginPath = ServerSubpath.maybeAddAsPrefix("/login.html")

        get(loginPath) { ctx ->
            val locale: Locale = LocalizationHelper.ctxToLocale(ctx)
            ctx.header("content-type", "text/html")
            val httpCacheSeconds = 1.days.inWholeSeconds
            ctx.header("cache-control", "max-age=$httpCacheSeconds")
            ctx.render(
                "Login.jte",
                mapOf(
                    "locale" to locale,
                    "error" to "",
                ),
            )
        }

        post(loginPath) { ctx ->
            val username = ctx.formParam("user")
            val password = ctx.formParam("pass")
            val isValid =
                username == serverConfig.authUsername.value &&
                    password == serverConfig.authPassword.value

            if (isValid) {
                val redirect = ctx.queryParam("redirect") ?: ServerSubpath.maybeAddAsPrefix("/")
                val uri = URI(redirect)
                if (uri.host != null || uri.scheme != null) {
                    throw IllegalArgumentException("Given redirect is not relative, refusing")
                }
                // NOTE: We currently have no session handler attached.
                // Thus, all sessions are stored in memory and not persisted.
                // Furthermore, default session timeout appears to be 30m
                ctx.header("Location", redirect)
                ctx.sessionAttribute("logged-in", username)
                throw RedirectResponse(HttpStatus.SEE_OTHER)
            }

            val locale: Locale = LocalizationHelper.ctxToLocale(ctx)
            ctx.header("content-type", "text/html")
            ctx.req().session.invalidate()
            ctx.render(
                "Login.jte",
                mapOf(
                    "locale" to locale,
                    "error" to "Invalid username or password",
                ),
            )
        }

        beforeMatched { ctx ->
            val isWebManifest =
                listOf("site.webmanifest", "manifest.json", "login.html").any {
                    ctx.path().endsWith(it)
                }
            val isPageIcon =
                ctx.path().startsWith('/') &&
                    !ctx.path().substring(1).contains('/') &&
                    listOf(".png", ".jpg", ".ico").any { ctx.path().endsWith(it) }
            val isPreFlight = ctx.method() == HandlerType.OPTIONS
            val isApi = ctx.path().startsWith(ServerSubpath.maybeAddAsPrefix("/api/"))

            val requiresAuthentication = !isPreFlight && !isPageIcon && !isWebManifest
            if (!requiresAuthentication) {
                return@beforeMatched
            }

            val authMode = serverConfig.authMode.value

            fun credentialsValid(): Boolean {
                val basicAuthCredentials = ctx.basicAuthCredentials() ?: return false
                val (username, password) = basicAuthCredentials
                return username == serverConfig.authUsername.value &&
                    password == serverConfig.authPassword.value
            }

            fun cookieValid(): Boolean {
                val username = ctx.sessionAttribute<String>("logged-in") ?: return false
                return username == serverConfig.authUsername.value
            }

            if (authMode == AuthMode.SIMPLE_LOGIN && !cookieValid() && !isApi) {
                val url =
                    "$loginPath?redirect=" +
                        URLEncoder.encode(ctx.path() + (ctx.queryString()?.let { "?" + it } ?: ""), Charsets.UTF_8)
                ctx.header("Location", url)
                throw RedirectResponse(HttpStatus.SEE_OTHER)
            }

            if (authMode == AuthMode.BASIC_AUTH && !credentialsValid()) {
                ctx.header("WWW-Authenticate", "Basic")
                throw UnauthorizedResponse()
            }

            ctx.setAttribute(Attribute.TachideskUser, getUserFromContext(ctx))
            ctx.setAttribute(Attribute.TachideskBasic, credentialsValid())
        }

        wsBefore {
            it.onConnect { ctx ->
                ctx.setAttribute(Attribute.TachideskUser, getUserFromWsContext(ctx))
            }
        }

        exception(NullPointerException::class.java) { e, ctx ->
            logger.error(e) { "NullPointerException while handling the request" }
            ctx.status(404)
        }
        exception(NoSuchElementException::class.java) { e, ctx ->
            logger.error(e) { "NoSuchElementException while handling the request" }
            ctx.status(404)
        }
        exception(IOException::class.java) { e, ctx ->
            logger.error(e) { "IOException while handling the request" }
            ctx.status(500)
            ctx.result(e.message ?: "Internal Server Error")
        }

        exception(IllegalArgumentException::class.java) { e, ctx ->
            logger.error(e) { "IllegalArgumentException while handling the request" }
            ctx.status(400)
            ctx.result(e.message ?: "Bad Request")
        }

        exception(UnauthorizedException::class.java) { e, ctx ->
            logger.error(e) { "UnauthorizedException while handling the request" }
            ctx.status(HttpStatus.UNAUTHORIZED)
            ctx.result(e.message ?: "Unauthorized")
        }

        exception(ForbiddenException::class.java) { e, ctx ->
            logger.error(e) { "ForbiddenException while handling the request" }
            ctx.status(HttpStatus.FORBIDDEN)
            ctx.result(e.message ?: "Forbidden")
        }

        exception(ServletException::class.java) { e, ctx ->
            logger.error(e) { "Jakarta Exception while handling the request" }
            val rootCause = e.rootCause
            if (rootCause is HttpException) {
                ctx.status(rootCause.code)
                ctx.result(rootCause.reason ?: "Forbidden")
            } else {
                ctx.status(500)
            }
        }
    }

    // private fun getOpenApiOptions(): OpenApiOptions {
    //     val applicationInfo =
    //         Info().apply {
    //             version("1.0")
    //             description("Suwayomi-Server Api")
    //         }
    //     return OpenApiOptions(applicationInfo).apply {
    //         path("/api/openapi.json")
    //         swagger(
    //             SwaggerOptions("/api/swagger-ui").apply {
    //                 title("Suwayomi-Server Swagger Documentation")
    //             },
    //         )
    //     }
    // }

    sealed class Attribute<T : Any>(
        val name: String,
    ) {
        data object TachideskUser : Attribute<UserType>("user")

        data object TachideskBasic : Attribute<Boolean>("basicAuthValid")
    }

    private fun <T : Any> Context.setAttribute(
        attribute: Attribute<T>,
        value: T,
    ) {
        attribute(attribute.name, value)
    }

    private fun <T : Any> WsContext.setAttribute(
        attribute: Attribute<T>,
        value: T,
    ) {
        attribute(attribute.name, value)
    }

    fun <T : Any> Context.getAttribute(attribute: Attribute<T>): T = attribute(attribute.name)!!

    fun <T : Any> WsContext.getAttribute(attribute: Attribute<T>): T = attribute(attribute.name)!!

    fun <T : Any> WsContext.getAttributeOrSet(
        attribute: Attribute<T>,
        replaceIf: (T) -> Boolean = { false },
        set: () -> T,
    ): T {
        var item: T? = attribute(attribute.name)

        if (item != null && replaceIf(item)) {
            item = null
        }

        return item ?: set().also { setAttribute(attribute, it) }
    }

    fun getIPv4Addresses(): List<String> =
        NetworkInterface
            .getNetworkInterfaces()
            .asSequence()
            .flatMap { networkInterface ->
                if (!networkInterface.isUp || networkInterface.isLoopback) {
                    return@flatMap emptySequence()
                }

                networkInterface.inetAddresses
                    .asSequence()
                    .filterIsInstance<Inet4Address>()
                    .map { address -> address.hostAddress }
            }.toList()
}
