package suwayomi.tachidesk.server

/*
 * Copyright (C) Contributors to the Suwayomi project
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

import io.github.oshai.kotlinlogging.KotlinLogging
import java.util.LinkedHashMap

/**
 * Komu: records monotonic phase durations during embedded server startup and
 * formats a single privacy-safe summary line (phase names and milliseconds
 * only; no paths, URLs, titles, or credentials).
 */
internal class StartupPhaseTimer(
    private val nowNanos: () -> Long = System::nanoTime,
) {
    private val logger = KotlinLogging.logger {}
    private val startedAtNanos = nowNanos()
    private val phasesMs = LinkedHashMap<String, Long>()

    fun <T> measure(
        phase: String,
        block: () -> T,
    ): T {
        val start = nowNanos()
        try {
            return block()
        } finally {
            val elapsedMs = ((nowNanos() - start) / NANOS_PER_MILLI).coerceAtLeast(0L)
            synchronized(phasesMs) {
                phasesMs[phase] = (phasesMs[phase] ?: 0L) + elapsedMs
            }
        }
    }

    fun formatSummary(): String {
        val totalMs = ((nowNanos() - startedAtNanos) / NANOS_PER_MILLI).coerceAtLeast(0L)
        val snapshot = synchronized(phasesMs) { LinkedHashMap(phasesMs) }
        val parts =
            buildList {
                ORDERED_PHASES.forEach { phase ->
                    snapshot.remove(phase)?.let { add("$phase=$it") }
                }
                snapshot.forEach { (phase, ms) -> add("$phase=$ms") }
                add("total=$totalMs")
            }
        return "Startup phases (ms): ${parts.joinToString(" ")}"
    }

    fun logSummary() {
        logger.info { formatSummary() }
    }

    companion object {
        private const val NANOS_PER_MILLI = 1_000_000L

        internal val ORDERED_PHASES =
            listOf(
                "config",
                "koin",
                "androidCompat",
                "conf",
                "db",
                "localSource",
                "checkpoint",
                "javalin",
            )
    }
}
