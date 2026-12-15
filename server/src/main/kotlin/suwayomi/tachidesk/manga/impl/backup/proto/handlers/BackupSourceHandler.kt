package suwayomi.tachidesk.manga.impl.backup.proto.handlers

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import app.komu.sources.KnownSources
import org.jetbrains.exposed.v1.core.inList
import org.jetbrains.exposed.v1.jdbc.selectAll
import suwayomi.tachidesk.manga.impl.Source
import suwayomi.tachidesk.manga.impl.Source.modifySourceMetas
import suwayomi.tachidesk.manga.impl.backup.BackupFlags
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupManga
import suwayomi.tachidesk.manga.impl.backup.proto.models.BackupSource
import suwayomi.tachidesk.manga.model.table.SourceTable
import suwayomi.tachidesk.server.database.dbTransaction

object BackupSourceHandler {
    fun backup(
        backupMangas: List<BackupManga>,
        flags: BackupFlags,
    ): List<BackupSource> =
        dbTransaction {
            val inLibraryMangaSourceIds =
                backupMangas
                    .asSequence()
                    .map { it.source }
                    .distinct()
                    .toList()
            val sourceRows =
                SourceTable
                    .selectAll()
                    .where { SourceTable.id inList inLibraryMangaSourceIds }
                    .associate { it[SourceTable.id].value to it[SourceTable.name] }
            // Komu: a source no installed extension names (no record, a blank name or the
            // bare id) keeps the name its extension store gives it.
            val sourceNames =
                sourceRows.mapNotNull { (id, name) -> KnownSources.usableName(name, id)?.let { id to it } }.toMap()
            val storeNames = KnownSources.storeNames(inLibraryMangaSourceIds.filterNot { it in sourceNames })
            val sourceToMeta =
                if (flags.includeClientData) {
                    Source.getSourcesMetaMaps(sourceRows.keys.toList())
                } else {
                    emptyMap()
                }

            inLibraryMangaSourceIds
                .map { mangaSourceId ->
                    BackupSource(
                        sourceNames[mangaSourceId] ?: storeNames[mangaSourceId] ?: sourceRows[mangaSourceId] ?: "",
                        mangaSourceId,
                    ).apply {
                        if (flags.includeClientData) {
                            this.meta = sourceToMeta[mangaSourceId] ?: emptyMap()
                        }
                    }
                }.toList()
        }

    fun restore(backupSources: List<BackupSource>) {
        modifySourceMetas(backupSources.associateBy { it.sourceId }.mapValues { it.value.meta })
    }
}
