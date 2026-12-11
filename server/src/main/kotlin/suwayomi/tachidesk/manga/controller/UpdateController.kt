package suwayomi.tachidesk.manga.controller

import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.http.BadRequestResponse
import io.javalin.http.HttpStatus
import io.javalin.websocket.WsConfig
import suwayomi.tachidesk.manga.impl.Category
import suwayomi.tachidesk.manga.impl.Chapter
import suwayomi.tachidesk.manga.impl.update.IUpdater
import suwayomi.tachidesk.manga.impl.update.LibraryUpdateStarted
import suwayomi.tachidesk.manga.impl.update.LibraryUpdateStopped
import suwayomi.tachidesk.manga.impl.update.UpdateStatus
import suwayomi.tachidesk.manga.impl.update.UpdaterSocket
import suwayomi.tachidesk.manga.model.dataclass.RecentChaptersPage
import suwayomi.tachidesk.server.JavalinSetup.Attribute
import suwayomi.tachidesk.server.JavalinSetup.future
import suwayomi.tachidesk.server.JavalinSetup.getAttribute
import suwayomi.tachidesk.server.user.requireUser
import suwayomi.tachidesk.server.util.formParam
import suwayomi.tachidesk.server.util.handler
import suwayomi.tachidesk.server.util.pathParam
import suwayomi.tachidesk.server.util.queryParam
import suwayomi.tachidesk.server.util.withOperation
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

object UpdateController {
    private val logger = KotlinLogging.logger { }

    /** get recently updated manga chapters */
    val recentChapters =
        handler(
            pathParam<Int>("pageNum"),
            queryParam<Long?>("beforeFetchedAt"),
            queryParam<Int?>("beforeId"),
            documentWith = {
                withOperation {
                    summary("Updates fetch")
                    description("Get recently updated manga chapters")
                }
            },
            behaviorOf = { ctx, pageNum, beforeFetchedAt, beforeId ->
                ctx.getAttribute(Attribute.TachideskUser).requireUser()
                if (pageNum < 0 || (beforeFetchedAt == null) != (beforeId == null) ||
                    (beforeFetchedAt != null && beforeFetchedAt < 0) || (beforeId != null && beforeId <= 0)
                ) {
                    throw BadRequestResponse("Use a nonnegative page and a complete, valid recent-chapter cursor")
                }
                ctx.future {
                    future {
                        Chapter.getRecentChapters(pageNum, beforeFetchedAt, beforeId)
                    }.thenApply { ctx.json(it) }
                }
            },
            withResults = {
                json<RecentChaptersPage>(HttpStatus.OK)
            },
        )

    val categoryUpdate =
        handler(
            formParam<Int?>("categoryId"),
            documentWith = {
                withOperation {
                    summary("Updater start")
                    description("Starts the updater")
                }
            },
            behaviorOf = { ctx, categoryId ->
                ctx.getAttribute(Attribute.TachideskUser).requireUser()
                val updater = Injekt.get<IUpdater>()
                if (categoryId == null) {
                    logger.info { "Adding Library to Update Queue" }
                    // Komu: the run's identity, carried by its statuses.
                    val runId =
                        updater.startLibraryUpdate(
                            Category.getCategoryList(),
                            clear = true,
                            forceAll = false,
                        )
                    ctx.json(LibraryUpdateStarted(runId))
                } else {
                    val category = Category.getCategoryById(categoryId)
                    if (category != null) {
                        val runId =
                            updater.startLibraryUpdate(
                                listOf(category),
                                clear = true,
                                forceAll = true,
                            )
                        ctx.json(LibraryUpdateStarted(runId))
                    } else {
                        logger.info { "No Category found" }
                        ctx.status(HttpStatus.BAD_REQUEST)
                    }
                }
            },
            withResults = {
                json<LibraryUpdateStarted>(HttpStatus.OK)
                httpCode(HttpStatus.BAD_REQUEST)
            },
        )

    fun categoryUpdateWS(ws: WsConfig) {
        ws.onConnect { ctx ->
            ctx.getAttribute(Attribute.TachideskUser).requireUser()
            UpdaterSocket.addClient(ctx)
        }
        ws.onMessage { ctx ->
            UpdaterSocket.handleRequest(ctx)
        }
        ws.onClose { ctx ->
            UpdaterSocket.removeClient(ctx)
        }
    }

    val updateSummary =
        handler(
            documentWith = {
                withOperation {
                    summary("Updater summary")
                    description("Gets the latest updater summary")
                }
            },
            behaviorOf = { ctx ->
                ctx.getAttribute(Attribute.TachideskUser).requireUser()
                val updater = Injekt.get<IUpdater>()
                ctx.json(updater.statusDeprecated.value)
            },
            withResults = {
                json<UpdateStatus>(HttpStatus.OK)
            },
        )

    val reset =
        handler(
            // Komu: optional; a stop naming a run that is no longer current changes nothing.
            formParam<String?>("runId"),
            documentWith = {
                withOperation {
                    summary("Updater reset")
                    description("Stops and resets the Updater")
                }
            },
            behaviorOf = { ctx, runId ->
                ctx.getAttribute(Attribute.TachideskUser).requireUser()
                val updater = Injekt.get<IUpdater>()
                logger.info { "Resetting Updater" }
                ctx.future {
                    future {
                        updater.stopLibraryUpdate(runId)
                    }.thenApply {
                        ctx.json(it)
                    }
                }
            },
            withResults = {
                json<LibraryUpdateStopped>(HttpStatus.OK)
            },
        )
}
