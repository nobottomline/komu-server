/*
 * Copyright (C) Contributors to the Komu project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */
package app.komu.network.controller

import io.github.oshai.kotlinlogging.KotlinLogging
import io.javalin.apibuilder.ApiBuilder.delete
import io.javalin.apibuilder.ApiBuilder.get
import io.javalin.apibuilder.ApiBuilder.path
import io.javalin.apibuilder.ApiBuilder.post
import io.javalin.http.Context
import io.javalin.http.HttpStatus
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import suwayomi.tachidesk.manga.impl.extension.ExtensionStoreEgress
import suwayomi.tachidesk.manga.impl.extension.ExtensionStoreEgressRefused
import suwayomi.tachidesk.manga.impl.extension.ExtensionStoreService
import suwayomi.tachidesk.manga.impl.extension.ExtensionsList
import suwayomi.tachidesk.manga.model.dataclass.ExtensionStore
import suwayomi.tachidesk.server.serverConfig

/**
 * Compatibility REST adapter for Komu's iOS client.
 *
 * Suwayomi's current extension-store domain is intentionally authoritative:
 * POST validates the submitted HTTPS store URL, fetches and validates store
 * metadata under [ExtensionStoreEgress], and commits it atomically with
 * insert-only semantics so concurrent requests cannot overwrite an existing
 * registration's signing key. DELETE removes the store locally (including known
 * GitHub raw aliases) and synchronizes preferences through
 * [ExtensionStoreService].
 */
object KomuRepoController {
    private val logger = KotlinLogging.logger {}
    private val json = Json { ignoreUnknownKeys = true }

    @Serializable
    data class RepoBody(
        val url: String,
    )

    internal data class AddRepoOutcome(
        val status: HttpStatus,
        val error: String? = null,
        val stores: List<String>? = null,
    )

    internal fun addRepo(
        requestedUrl: String?,
        egress: ExtensionStoreEgress = ExtensionStoreService.egress,
        fetchStore: suspend (String) -> ExtensionStore = ExtensionStoreService::fetch,
        onAdded: () -> Unit = { refreshExtensions("post-add") },
    ): AddRepoOutcome {
        if (requestedUrl.isNullOrBlank()) {
            return AddRepoOutcome(HttpStatus.BAD_REQUEST, error = "url required")
        }
        val validatedUrl =
            try {
                egress.validateSubmittedStoreUrl(requestedUrl).toString()
            } catch (error: ExtensionStoreEgressRefused) {
                logger.warn {
                    "Rejected extension store URL (host=${ExtensionStoreEgress.sanitizedHostForLog(requestedUrl)}): ${error.message}"
                }
                return AddRepoOutcome(HttpStatus.BAD_REQUEST, error = "invalid extension store URL")
            }

        if (ExtensionStoreService.hasMatchingStore(validatedUrl)) {
            return AddRepoOutcome(HttpStatus.CONFLICT, error = "repo already added")
        }

        val store =
            runCatching {
                runBlocking { fetchStore(validatedUrl) }
            }.getOrElse { error ->
                logger.warn {
                    "Failed to validate extension store (host=${ExtensionStoreEgress.sanitizedHostForLog(validatedUrl)}, " +
                        "reason=${ExtensionStoreEgress.sanitizedErrorSummary(error)})"
                }
                return AddRepoOutcome(HttpStatus.BAD_GATEWAY, error = "extension store unavailable")
            }

        if (!ExtensionStoreService.addIfAbsent(store)) {
            return AddRepoOutcome(HttpStatus.CONFLICT, error = "repo already added")
        }

        ExtensionStoreService.syncDbToPrefs()
        onAdded()

        logger.info { "Added extension store (host=${ExtensionStoreEgress.sanitizedHostForLog(store.indexUrl)})" }
        return AddRepoOutcome(HttpStatus.CREATED, stores = serverConfig.extensionStores.value)
    }

    internal fun removeRepo(
        requestedUrl: String?,
        onRemoved: () -> Unit = {},
    ): AddRepoOutcome {
        if (requestedUrl.isNullOrBlank()) {
            return AddRepoOutcome(HttpStatus.BAD_REQUEST, error = "url required")
        }
        // Local removal and preference sync only; never block DELETE on remote store refreshes.
        ExtensionStoreService.removeMatchingAndSyncPrefs(requestedUrl)
        onRemoved()

        logger.info { "Removed extension store (host=${ExtensionStoreEgress.sanitizedHostForLog(requestedUrl)})" }
        return AddRepoOutcome(HttpStatus.OK, stores = serverConfig.extensionStores.value)
    }

    fun register() {
        path("komu/repos") {
            get { context ->
                context.json(serverConfig.extensionStores.value)
            }

            post { context ->
                val outcome = addRepo(context.repoUrlFromBody())
                context.writeOutcome(outcome)
            }

            delete { context ->
                val requestedUrl = context.repoUrlFromBody() ?: context.queryParam("url")?.trim()
                val outcome = removeRepo(requestedUrl)
                context.writeOutcome(outcome)
            }

            path("refresh") {
                post { context ->
                    refreshExtensions("manual-refresh")
                    context.status(HttpStatus.OK).json(serverConfig.extensionStores.value)
                }
            }
        }
    }

    private fun Context.writeOutcome(outcome: AddRepoOutcome) {
        if (outcome.error != null) {
            status(outcome.status).json(mapOf("error" to outcome.error))
        } else {
            status(outcome.status).json(outcome.stores ?: serverConfig.extensionStores.value)
        }
    }

    private fun Context.repoUrlFromBody(): String? =
        runCatching { json.decodeFromString<RepoBody>(body()).url.trim() }
            .getOrNull()
            ?.takeIf(String::isNotBlank)

    private fun refreshExtensions(reason: String) {
        runCatching { runBlocking { ExtensionsList.fetchExtensions() } }
            .onFailure { error -> logger.warn(error) { "Extension refresh failed ($reason)" } }
    }
}
