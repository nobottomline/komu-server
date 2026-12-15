/*
 * Copyright (C) Contributors to the Komu project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */
package app.komu.covers

import java.util.concurrent.ConcurrentHashMap

/**
 * Spaces out refresh attempts of a stale cover whose source keeps failing
 * (a dead site, a removed image, an uninstalled extension). The cover is
 * still served from the cache; only the attempt to replace it waits.
 *
 * Keyed by manga, not by cache directory: the temporary and the library
 * copy of one cover come from the same URL, so a dead source is asked once
 * per window whichever copy a request reads.
 *
 * Delays double per consecutive failure, from [initialDelayMillis] up to
 * [maximumDelayMillis]. A failure is tied to the `staleBefore` it was
 * recorded for, so a newer cover URL (a later `thumbnailUrlLastFetched`) is
 * tried at once; `Manga.supersedeThumbnail` also calls [succeeded], which
 * covers a second URL change within the same second. State is in memory
 * only: a restart tries again.
 */
class CoverRefreshBackoff(
    private val initialDelayMillis: Long = 60_000L,
    private val maximumDelayMillis: Long = 60 * 60_000L,
    private val maximumEntries: Int = 4096,
    private val clock: () -> Long = System::currentTimeMillis,
) {
    private class Failure(
        val staleBefore: Long,
        val count: Int,
        val retryAtMillis: Long,
    )

    private val failures = ConcurrentHashMap<Int, Failure>()

    /** Whether a refresh of [mangaId]'s cover, stale before [staleBefore], may run now. */
    fun allows(
        mangaId: Int,
        staleBefore: Long,
    ): Boolean {
        val failure = failures[mangaId] ?: return true
        return failure.staleBefore != staleBefore || clock() >= failure.retryAtMillis
    }

    fun failed(
        mangaId: Int,
        staleBefore: Long,
    ) {
        if (failures.size >= maximumEntries && !failures.containsKey(mangaId)) makeRoom()
        failures.compute(mangaId) { _, previous ->
            val count = if (previous?.staleBefore == staleBefore) previous.count + 1 else 1
            val delay = (initialDelayMillis shl (count - 1).coerceAtMost(20)).coerceIn(initialDelayMillis, maximumDelayMillis)
            Failure(staleBefore, count, clock() + delay)
        }
    }

    fun succeeded(mangaId: Int) {
        failures.remove(mangaId)
    }

    /** Drops expired entries; when every entry is still waiting, the one due soonest. */
    private fun makeRoom() {
        val now = clock()
        failures.entries.removeIf { it.value.retryAtMillis <= now }
        if (failures.size < maximumEntries) return
        failures.entries.minByOrNull { it.value.retryAtMillis }?.let { failures.remove(it.key, it.value) }
    }
}
