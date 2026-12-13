package suwayomi.tachidesk.manga.impl.extension

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import eu.kanade.tachiyomi.network.NetworkHelper
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.serialization.decodeFromByteArray
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.okio.decodeFromBufferedSource
import kotlinx.serialization.protobuf.ProtoBuf
import okio.Buffer
import okio.BufferedSource
import okio.buffer
import okio.gzip
import org.jetbrains.exposed.v1.core.ResultRow
import org.jetbrains.exposed.v1.core.and
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.jdbc.deleteWhere
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.update
import suwayomi.tachidesk.manga.impl.extension.github.NetworkExtensionStore
import suwayomi.tachidesk.manga.impl.extension.github.NetworkLegacyExtension
import suwayomi.tachidesk.manga.impl.extension.github.NetworkLegacyExtensionRepo
import suwayomi.tachidesk.manga.impl.extension.github.toExtensionInfo
import suwayomi.tachidesk.manga.impl.extension.github.toExtensionInfos
import suwayomi.tachidesk.manga.model.dataclass.ExtensionInfo
import suwayomi.tachidesk.manga.model.dataclass.ExtensionStore
import suwayomi.tachidesk.manga.model.table.ExtensionStoreTable
import suwayomi.tachidesk.manga.model.table.ExtensionTable
import suwayomi.tachidesk.server.serverConfig
import uy.kohesive.injekt.injectLazy
import kotlin.coroutines.cancellation.CancellationException

object ExtensionStoreService {
    private val logger = KotlinLogging.logger {}

    val network: NetworkHelper by injectLazy()
    val protoBuf: ProtoBuf by injectLazy()
    val json: Json by injectLazy()

    @Volatile
    internal var egress: ExtensionStoreEgress = ExtensionStoreEgress.default()

    suspend fun fetch(indexUrl: String): ExtensionStore = fetchInternal(indexUrl, depth = 0, visited = emptySet())

    private suspend fun fetchInternal(
        indexUrl: String,
        depth: Int,
        visited: Set<String>,
    ): ExtensionStore {
        if (depth > ExtensionStoreEgress.MAXIMUM_INDEX_V2_DEPTH) {
            throw ExtensionStoreEgressRefused("Exceeded maximum index_v2 redirect depth")
        }
        val normalizedInput = indexUrl.trim()
        if (normalizedInput in visited) {
            throw ExtensionStoreEgressRefused("Cycle detected while following index_v2")
        }
        var updatedIndexUrl: String = normalizedInput
        val nextVisited = visited + normalizedInput
        return try {
            val payload = egress.getBytes(network.client, updatedIndexUrl)
            Buffer().write(payload).decompressBounded(ExtensionStoreEgress.MAXIMUM_BYTES).use { source ->
                val networkStore =
                    when (source.peek().readByte()) {
                        // "[..."
                        0x5B.toByte() -> {
                            run {
                                updatedIndexUrl = ExtensionStoreEgress.siblingRepoJsonUrl(normalizedInput)
                                val repoBytes = egress.getBytes(network.client, updatedIndexUrl)
                                Buffer().write(repoBytes).use {
                                    json.decodeFromBufferedSource<NetworkLegacyExtensionRepo>(it)
                                }
                            }
                        }

                        // "{..."
                        0x7B.toByte() -> {
                            try {
                                json.decodeFromBufferedSource<NetworkLegacyExtensionRepo>(source.peek())
                            } catch (_: IllegalArgumentException) {
                                json.decodeFromBufferedSource<NetworkExtensionStore>(source)
                            }
                        }

                        else -> {
                            protoBuf.decodeFromByteArray<NetworkExtensionStore>(source.readByteArray())
                        }
                    }

                if (networkStore is NetworkLegacyExtensionRepo && networkStore.indexV2 != null) {
                    return fetchInternal(networkStore.indexV2, depth + 1, nextVisited)
                }

                networkStore.toExtensionStore(updatedIndexUrl)
            }
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error {
                "Failed to fetch extension store (host=${ExtensionStoreEgress.sanitizedHostForLog(indexUrl)}, " +
                    "reason=${ExtensionStoreEgress.sanitizedErrorSummary(e)})"
            }
            throw e
        }
    }

    /** Returns true if any registered store matches [url] directly or by local canonical GitHub alias. */
    fun hasMatchingStore(url: String): Boolean =
        ExtensionStoreArtifactLedger.withMutationLock {
            val targetKey = ExtensionStoreEgress.canonicalKey(url)
            val dbMatch =
                transaction {
                    ExtensionStoreTable
                        .selectAll()
                        .any { row ->
                            val existingUrl = row[ExtensionStoreTable.indexUrl]
                            existingUrl == url || ExtensionStoreEgress.canonicalKey(existingUrl) == targetKey
                        }
                }
            dbMatch ||
                serverConfig.extensionStores.value.any { existingUrl ->
                    existingUrl == url || ExtensionStoreEgress.canonicalKey(existingUrl) == targetKey
                }
        }

    /**
     * Atomically registers [store] only if no existing registration matches its
     * `indexUrl` or local canonical key. Never overwrites an existing store's
     * signing key or metadata.
     */
    fun addIfAbsent(store: ExtensionStore): Boolean =
        ExtensionStoreArtifactLedger.withMutationLock {
            transaction {
                val targetKey = ExtensionStoreEgress.canonicalKey(store.indexUrl)
                val collision =
                    ExtensionStoreTable
                        .selectAll()
                        .any { row ->
                            val existingUrl = row[ExtensionStoreTable.indexUrl]
                            existingUrl == store.indexUrl || ExtensionStoreEgress.canonicalKey(existingUrl) == targetKey
                        }
                if (collision) {
                    return@transaction false
                }
                ExtensionStoreTable.insert {
                    it[name] = store.name
                    it[badgeLabel] = store.badgeLabel
                    it[signingKey] = store.signingKey
                    it[contactWebsite] = store.contact.website
                    it[contactDiscord] = store.contact.discord
                    it[indexUrl] = store.indexUrl
                    it[isLegacy] = store.isLegacy
                    it[extensionListUrl] = store.extensionListUrl
                }
                true
            }
        }

    fun upsert(store: ExtensionStore): Unit =
        ExtensionStoreArtifactLedger.withMutationLock {
            transaction {
                val existing =
                    ExtensionStoreTable
                        .selectAll()
                        .where { ExtensionStoreTable.indexUrl eq store.indexUrl }
                        .firstOrNull()

                if (existing == null) {
                    ExtensionStoreTable.insert {
                        it[name] = store.name
                        it[badgeLabel] = store.badgeLabel
                        it[signingKey] = store.signingKey
                        it[contactWebsite] = store.contact.website
                        it[contactDiscord] = store.contact.discord
                        it[indexUrl] = store.indexUrl
                        it[isLegacy] = store.isLegacy
                        it[extensionListUrl] = store.extensionListUrl
                    }
                } else {
                    ExtensionStoreTable.update({ ExtensionStoreTable.indexUrl eq store.indexUrl }) {
                        it[name] = store.name
                        it[badgeLabel] = store.badgeLabel
                        it[signingKey] = store.signingKey
                        it[contactWebsite] = store.contact.website
                        it[contactDiscord] = store.contact.discord
                        it[isLegacy] = store.isLegacy
                        it[extensionListUrl] = store.extensionListUrl
                    }
                }
            }
        }

    fun remove(indexUrl: String): Int =
        ExtensionStoreArtifactLedger.withMutationLock {
            val deleted =
                transaction {
                    ExtensionStoreTable.deleteWhere { ExtensionStoreTable.indexUrl eq indexUrl }
                }
            if (deleted > 0) {
                ExtensionsList.reconcileExtensionDatabaseBlocking(emptyList(), emptyList())
            }
            deleted
        }

    fun removeAndSyncPrefs(indexUrl: String): Int =
        ExtensionStoreArtifactLedger.withMutationLock {
            val deleted = remove(indexUrl)
            val trimmed = indexUrl.trim()
            val targetKey = ExtensionStoreEgress.canonicalKey(trimmed)
            // Remove only the deleted store (and its canonical aliases) from preferences so
            // unrelated stores currently being fetched by syncPrefsToDb() are never dropped.
            serverConfig.extensionStores.value =
                serverConfig.extensionStores.value.filterNot { prefUrl ->
                    prefUrl == trimmed || ExtensionStoreEgress.canonicalKey(prefUrl) == targetKey
                }
            deleted
        }

    /**
     * Removes any store matching [url] directly or by local canonical GitHub alias
     * without making remote network requests, and immediately reconciles local
     * [ExtensionTable] availability from the remaining local store ledger while
     * preserving installed extensions.
     */
    fun removeMatching(url: String): Int =
        ExtensionStoreArtifactLedger.withMutationLock {
            val trimmed = url.trim()
            val targetKey = ExtensionStoreEgress.canonicalKey(trimmed)
            val deleted =
                transaction {
                    val matchingRows =
                        ExtensionStoreTable
                            .selectAll()
                            .filter { row ->
                                val existingUrl = row[ExtensionStoreTable.indexUrl]
                                existingUrl == trimmed || ExtensionStoreEgress.canonicalKey(existingUrl) == targetKey
                            }
                    if (matchingRows.isEmpty()) {
                        0
                    } else {
                        val matchingIds = matchingRows.map { it[ExtensionStoreTable.id] }
                        ExtensionStoreTable.deleteWhere { ExtensionStoreTable.id inList matchingIds }
                    }
                }
            if (deleted > 0) {
                ExtensionsList.reconcileExtensionDatabaseBlocking(emptyList(), emptyList())
            }
            deleted
        }

    fun removeMatchingAndSyncPrefs(url: String): Int =
        ExtensionStoreArtifactLedger.withMutationLock {
            val deleted = removeMatching(url)
            val trimmed = url.trim()
            val targetKey = ExtensionStoreEgress.canonicalKey(trimmed)
            // Remove only matching entries from preferences so unrelated stores still syncing
            // from preferences into the database are preserved.
            serverConfig.extensionStores.value =
                serverConfig.extensionStores.value.filterNot { prefUrl ->
                    prefUrl == trimmed || ExtensionStoreEgress.canonicalKey(prefUrl) == targetKey
                }
            deleted
        }

    /** A network response may update only the exact store registration that requested it. */
    internal fun refreshExistingStore(
        previous: ResultRow,
        store: ExtensionStore,
    ): Boolean =
        ExtensionStoreArtifactLedger.withMutationLock {
            transaction {
                val previousId = previous[ExtensionStoreTable.id]
                val current =
                    ExtensionStoreTable
                        .selectAll()
                        .where { ExtensionStoreTable.id eq previousId }
                        .singleOrNull() ?: return@transaction false
                if (ExtensionStoreTable.columns.any { current[it] != previous[it] }) return@transaction false
                if (store.indexUrl != previous[ExtensionStoreTable.indexUrl]) {
                    val targetKey = ExtensionStoreEgress.canonicalKey(store.indexUrl)
                    val collidesWithOther =
                        ExtensionStoreTable
                            .selectAll()
                            .any { row ->
                                row[ExtensionStoreTable.id] != previousId &&
                                    (
                                        row[ExtensionStoreTable.indexUrl] == store.indexUrl ||
                                            ExtensionStoreEgress.canonicalKey(row[ExtensionStoreTable.indexUrl]) == targetKey
                                    )
                            }
                    if (collidesWithOther) {
                        logger.warn {
                            "Skipping store refresh redirect to host=${ExtensionStoreEgress.sanitizedHostForLog(store.indexUrl)} " +
                                "because another registration owns it"
                        }
                        return@transaction false
                    }
                    ExtensionStoreTable.deleteWhere { ExtensionStoreTable.id eq previousId }
                }
                upsert(store)
                true
            }
        }

    suspend fun getAndRefresh(): List<ExtensionStore> {
        val stores =
            transaction {
                ExtensionStoreTable.selectAll().toList()
            }
        var needsPrefUpdate = false
        val updateStores =
            stores.mapNotNull { storeRow ->
                val oldIndexUrl = storeRow[ExtensionStoreTable.indexUrl]
                val oldName = storeRow[ExtensionStoreTable.name]
                try {
                    val store = fetch(oldIndexUrl)
                    if (!refreshExistingStore(storeRow, store)) return@mapNotNull null
                    if (store.indexUrl != oldIndexUrl) {
                        needsPrefUpdate = true
                    }
                    store
                } catch (e: Exception) {
                    if (e is CancellationException) throw e
                    logger.warn {
                        "Failed to fetch extension store '$oldName' (host=${ExtensionStoreEgress.sanitizedHostForLog(oldIndexUrl)}, " +
                            "reason=${ExtensionStoreEgress.sanitizedErrorSummary(e)})"
                    }
                    null
                }
            }
        if (needsPrefUpdate) syncDbToPrefs()
        return updateStores
    }

    fun syncDbToPrefs() =
        ExtensionStoreArtifactLedger.withMutationLock {
            val dbStores =
                transaction {
                    ExtensionStoreTable
                        .selectAll()
                        .map { it[ExtensionStoreTable.indexUrl] }
                        .toSet()
                }

            val currentPrefs = serverConfig.extensionStores.value.toSet()
            val toAdd = dbStores - currentPrefs
            val toRemove = currentPrefs - dbStores

            if (toAdd.isNotEmpty()) {
                serverConfig.extensionStores.value = (serverConfig.extensionStores.value + toAdd).distinct()
            }

            if (toRemove.isNotEmpty()) {
                serverConfig.extensionStores.value = serverConfig.extensionStores.value.filterNot { it in toRemove }
            }
        }

    suspend fun syncPrefsToDb() {
        val prefUrls = serverConfig.extensionStores.value.toSet()
        val prefCanonicalKeys = prefUrls.mapTo(mutableSetOf()) { ExtensionStoreEgress.canonicalKey(it) }

        val dbRows =
            transaction {
                ExtensionStoreTable.selectAll().toList()
            }
        val dbCanonicalKeys = dbRows.mapTo(mutableSetOf()) { ExtensionStoreEgress.canonicalKey(it[ExtensionStoreTable.indexUrl]) }

        // Match prefs against existing DB registrations by canonical key first so a GitHub alias
        // in preferences never deletes or overwrites an existing registered store and its signingKey.
        val toAdd = prefUrls.filter { ExtensionStoreEgress.canonicalKey(it) !in dbCanonicalKeys }
        val toRemove =
            dbRows
                .filter { ExtensionStoreEgress.canonicalKey(it[ExtensionStoreTable.indexUrl]) !in prefCanonicalKeys }
                .map { it[ExtensionStoreTable.indexUrl] }
                .toMutableSet()
        var needsPrefUpdate =
            toRemove.isNotEmpty() ||
                prefUrls.any { prefUrl ->
                    dbRows.none { it[ExtensionStoreTable.indexUrl] == prefUrl } &&
                        ExtensionStoreEgress.canonicalKey(prefUrl) in dbCanonicalKeys
                }

        toAdd.forEach { url ->
            try {
                val store = fetch(url)
                val requestedKey = ExtensionStoreEgress.canonicalKey(url)
                val storeKey = ExtensionStoreEgress.canonicalKey(store.indexUrl)
                val committed =
                    ExtensionStoreArtifactLedger.withMutationLock {
                        // A concurrent DELETE may have removed this store from preferences while fetch() ran.
                        // Never resurrect a store that is no longer present in the live preferences snapshot.
                        val livePrefKeys =
                            serverConfig.extensionStores.value.mapTo(mutableSetOf()) {
                                ExtensionStoreEgress.canonicalKey(it)
                            }
                        if (requestedKey !in livePrefKeys && storeKey !in livePrefKeys) {
                            return@withMutationLock null
                        }
                        addIfAbsent(store)
                    }
                if (committed == null) {
                    return@forEach
                }
                toRemove.removeAll { it == store.indexUrl || ExtensionStoreEgress.canonicalKey(it) == storeKey }
                if (store.indexUrl != url || !committed) {
                    needsPrefUpdate = true
                }
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                logger.warn {
                    "Failed to sync preference store (host=${ExtensionStoreEgress.sanitizedHostForLog(url)}, " +
                        "reason=${ExtensionStoreEgress.sanitizedErrorSummary(e)}) to database"
                }
            }
        }

        if (toRemove.isNotEmpty()) {
            ExtensionStoreArtifactLedger.withMutationLock {
                val livePrefKeys =
                    serverConfig.extensionStores.value.mapTo(mutableSetOf()) {
                        ExtensionStoreEgress.canonicalKey(it)
                    }
                toRemove
                    .filter { ExtensionStoreEgress.canonicalKey(it) !in livePrefKeys }
                    .forEach { removeMatching(it) }
            }
        }
        if (needsPrefUpdate) {
            syncDbToPrefs()
        }
    }

    suspend fun getExtensions(store: ExtensionStore): List<ExtensionInfo> {
        val extensions =
            if (store.extensionListUrl != null) {
                val payload = egress.getBytes(network.client, store.extensionListUrl)
                Buffer().write(payload).decompressBounded(ExtensionStoreEgress.MAXIMUM_BYTES).use { source ->
                    when (source.peek().readByte()) {
                        // "{..."
                        0x7B.toByte() -> {
                            json.decodeFromBufferedSource<NetworkExtensionStore.ExtensionList>(source)
                        }

                        else -> {
                            protoBuf.decodeFromByteArray<NetworkExtensionStore.ExtensionList>(
                                source.readByteArray(),
                            )
                        }
                    }.toExtensionInfos(store)
                }
            } else if (!store.isLegacy) {
                val payload = egress.getBytes(network.client, store.indexUrl)
                Buffer().write(payload).decompressBounded(ExtensionStoreEgress.MAXIMUM_BYTES).use { source ->
                    when (source.peek().readByte()) {
                        // "{..."
                        0x7B.toByte() -> json.decodeFromBufferedSource<NetworkExtensionStore>(source)

                        else -> protoBuf.decodeFromByteArray<NetworkExtensionStore>(source.readByteArray())
                    }.extensionList!!
                        .toExtensionInfos(store)
                }
            } else {
                val storeBaseUrl = ExtensionStoreEgress.legacyStoreBaseUrl(store.indexUrl)
                val legacyIndexUrl = ExtensionStoreEgress.siblingLegacyIndexUrl(store.indexUrl)
                val payload = egress.getBytes(network.client, legacyIndexUrl)
                Buffer().write(payload).use { source ->
                    json
                        .decodeFromBufferedSource<List<NetworkLegacyExtension>>(source)
                        .map { it.toExtensionInfo(store, storeBaseUrl) }
                }
            }
        return extensions
    }

    private fun BufferedSource.decompressBounded(maxBytes: Int): BufferedSource {
        val isGzip =
            peek().use { peeked ->
                try {
                    peeked.readShort().toInt() == 0x1f8b
                } catch (_: Exception) {
                    false
                }
            }
        if (!isGzip) return this
        return gzip().buffer().use { gunzipped ->
            val out = Buffer()
            var total = 0L
            val chunk = ByteArray(8192)
            while (true) {
                val read = gunzipped.read(chunk)
                if (read < 0) break
                total += read
                if (total > maxBytes) {
                    throw ExtensionStoreEgressRefused("Decompressed store payload exceeds size limit")
                }
                out.write(chunk, 0, read)
            }
            out
        }
    }
}
