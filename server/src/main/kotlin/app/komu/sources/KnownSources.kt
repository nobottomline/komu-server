/*
 * Copyright (C) Contributors to the Komu project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */
package app.komu.sources

import eu.kanade.tachiyomi.source.local.LocalSource
import kotlinx.serialization.Serializable
import org.jetbrains.exposed.v1.core.SortOrder
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.core.inSubQuery
import org.jetbrains.exposed.v1.jdbc.select
import org.jetbrains.exposed.v1.jdbc.selectAll
import suwayomi.tachidesk.manga.model.dataclass.ContentWarning
import suwayomi.tachidesk.manga.model.table.ExtensionStoreEntryTable
import suwayomi.tachidesk.manga.model.table.ExtensionStoreSourceTable
import suwayomi.tachidesk.manga.model.table.ExtensionTable
import suwayomi.tachidesk.manga.model.table.MangaTable
import suwayomi.tachidesk.manga.model.table.SourceTable
import suwayomi.tachidesk.server.database.dbTransaction

/**
 * Every source the server can name for the user's manga, whether or not it
 * can run it: the installed extensions' sources (`SourceTable`, including
 * those whose JAR fails to load, which `/api/v1/source/list` skips) and,
 * for sources a manga refers to that no installed extension names, their
 * listing in the configured extension stores (`ExtensionStoreSourceTable`),
 * which covers an uninstalled extension's titles. The thousands of other
 * store listings are left out.
 *
 * A name is usable when it is not blank and not the bare id (what a
 * source without a record is called); a record without one falls back to
 * the store listing.
 *
 * Read-only over existing tables: no schema change, and the upstream
 * source list and GraphQL `SourceType` keep their meaning.
 */
object KnownSources {
    @Serializable
    data class KnownSource(
        val id: String,
        val name: String,
        val lang: String,
        val displayName: String,
        /** The source's extension is installed (it may still fail to load). */
        val isInstalled: Boolean,
        val extPkgName: String?,
        val isNsfw: Boolean,
    )

    /** Sorted by name, then language, then id; named installed sources win over store listings of the same id. */
    fun list(): List<KnownSource> =
        dbTransaction {
            val installed =
                (SourceTable leftJoin ExtensionTable)
                    .selectAll()
                    .mapNotNull { row ->
                        val id = row[SourceTable.id].value
                        val name = usableName(row[SourceTable.name], id) ?: return@mapNotNull null
                        known(
                            id = id,
                            name = name,
                            lang = row[SourceTable.lang],
                            isInstalled = row.getOrNull(ExtensionTable.isInstalled) ?: false,
                            extPkgName = row.getOrNull(ExtensionTable.pkgName),
                            contentWarning = row[SourceTable.contentWarning],
                        )
                    }
            val installedIds = installed.mapTo(HashSet()) { it.id.toLong() }
            val listed =
                storeRows()
                    .filter { it.id !in installedIds }
                    .distinctBy { it.id }
                    .map {
                        known(
                            id = it.id,
                            name = it.name,
                            lang = it.lang,
                            isInstalled = false,
                            extPkgName = it.pkgName,
                            contentWarning = it.contentWarning,
                        )
                    }
            (installed + listed).sortedWith(
                compareBy<KnownSource, String>(String.CASE_INSENSITIVE_ORDER) { it.name }
                    .thenBy { it.lang }
                    .thenBy { it.id.toLong() },
            )
        }

    /**
     * The names the extension stores give [sourceIds], for sources no
     * installed extension provides; the first listing wins (by store entry).
     */
    fun storeNames(sourceIds: Collection<Long>): Map<Long, String> {
        if (sourceIds.isEmpty()) return emptyMap()
        return dbTransaction {
            ExtensionStoreSourceTable
                .select(ExtensionStoreSourceTable.sourceId, ExtensionStoreSourceTable.name)
                .where { ExtensionStoreSourceTable.sourceId inList sourceIds }
                .orderBy(ExtensionStoreSourceTable.id to SortOrder.ASC)
                .mapNotNull { row ->
                    val id = row[ExtensionStoreSourceTable.sourceId]
                    usableName(row[ExtensionStoreSourceTable.name], id)?.let { id to it }
                }.distinctBy { it.first }
                .toMap()
        }
    }

    private class StoreRow(
        val id: Long,
        val name: String,
        val lang: String,
        val pkgName: String,
        val contentWarning: Int,
    )

    /** `null` for a blank name or the bare id. */
    internal fun usableName(
        name: String,
        id: Long,
    ): String? = name.takeUnless { it.isBlank() || it.trim() == id.toString() }

    /** Store listings of the sources the user's manga refer to. */
    private fun storeRows(): List<StoreRow> =
        (ExtensionStoreSourceTable innerJoin ExtensionStoreEntryTable)
            .selectAll()
            .where { ExtensionStoreSourceTable.sourceId inSubQuery MangaTable.select(MangaTable.sourceReference).withDistinct() }
            .orderBy(ExtensionStoreSourceTable.id to SortOrder.ASC)
            .mapNotNull { row ->
                val id = row[ExtensionStoreSourceTable.sourceId]
                val name = usableName(row[ExtensionStoreSourceTable.name], id) ?: return@mapNotNull null
                StoreRow(
                    id = id,
                    name = name,
                    lang = row[ExtensionStoreSourceTable.lang],
                    pkgName = row[ExtensionStoreEntryTable.pkgName],
                    contentWarning = maxOf(row[ExtensionStoreSourceTable.contentWarning], row[ExtensionStoreEntryTable.contentWarning]),
                )
            }

    private fun known(
        id: Long,
        name: String,
        lang: String,
        isInstalled: Boolean,
        extPkgName: String?,
        contentWarning: Int,
    ) = KnownSource(
        id = id.toString(),
        name = name,
        lang = lang,
        // As `HttpSource.toString`, which `/api/v1/source/list` reports; the
        // local source's language is an internal marker, not a language.
        displayName = if (lang.isBlank() || lang == LocalSource.LANG) name else "$name (${lang.uppercase()})",
        isInstalled = isInstalled,
        extPkgName = extPkgName,
        isNsfw = contentWarning >= ContentWarning.MIXED.ordinal,
    )
}
