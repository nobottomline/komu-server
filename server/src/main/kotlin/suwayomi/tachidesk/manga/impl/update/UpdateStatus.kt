package suwayomi.tachidesk.manga.impl.update

import com.fasterxml.jackson.annotation.JsonIgnore
import suwayomi.tachidesk.manga.model.dataclass.CategoryDataClass
import suwayomi.tachidesk.manga.model.dataclass.MangaDataClass

/**
 * Komu (additive): which library update run a status belongs to, the run's
 * outcome, and the order of status emissions.
 *
 * - [runId] identifies one library update request (returned by
 *   `POST update/fetch`); `null` before any run since the server started.
 * - [runState] is that run's state; COMPLETED, CANCELLED and FAILED are
 *   terminal and are always delivered in an emission. A stop makes an
 *   active run CANCELLING at once (its work is being cancelled; `running`
 *   stays true) and CANCELLED once every coroutine of the run has exited,
 *   so CANCELLED means the run does no more work. Clients that predate
 *   CANCELLING read it as an unknown, non-terminal state.
 * - [sequence] increases by one with every status emission (WebSocket and
 *   `update/summary` carry the value of the latest emission). A snapshot
 *   (on connect, on request) repeats the latest emission's sequence, so a
 *   client correlating by run and sequence can tell snapshots from news.
 * - [serverInstanceId] identifies this server process: runs and sequences
 *   do not survive a restart, and a client sees the restart as a new id.
 */
enum class UpdateRunState {
    QUEUED,
    RUNNING,
    COMPLETED,
    CANCELLING,
    CANCELLED,
    FAILED,
    ;

    val isTerminal: Boolean get() = this == COMPLETED || this == CANCELLED || this == FAILED
}

/** Komu (additive): the response of `POST update/fetch`. */
data class LibraryUpdateStarted(
    val runId: String,
)

/**
 * Komu (additive): the response of `POST update/reset`: the current run and
 * its state after the stop. A stop of an active run leaves it CANCELLING; a
 * stop naming a run that is no longer current, or one that already ended,
 * changes nothing and reports the run that is current.
 */
data class LibraryUpdateStopped(
    val runId: String?,
    val runState: UpdateRunState?,
)

data class UpdateStatus(
    val categoryStatusMap: Map<CategoryUpdateStatus, List<CategoryDataClass>> = emptyMap(),
    val mangaStatusMap: Map<JobStatus, List<MangaDataClass>> = emptyMap(),
    val running: Boolean = false,
    @JsonIgnore
    val numberOfJobs: Int = 0,
    val runId: String? = null,
    val runState: UpdateRunState? = null,
    val sequence: Long = 0,
    val serverInstanceId: String? = null,
) {
    constructor(
        categories: Map<CategoryUpdateStatus, List<CategoryDataClass>>,
        jobs: List<UpdateJob>,
        skippedMangas: List<MangaDataClass>,
        running: Boolean,
    ) : this(
        categories,
        mangaStatusMap =
            jobs
                .groupBy { it.status }
                .mapValues { entry ->
                    entry.value.map { it.manga }
                }.plus(Pair(JobStatus.SKIPPED, skippedMangas)),
        running = running,
        numberOfJobs = jobs.size,
    )
}

data class UpdateUpdates(
    val isRunning: Boolean = false,
    val categoryUpdates: List<CategoryUpdateJob>,
    val mangaUpdates: List<UpdateJob>,
    val totalJobs: Int,
    val finishedJobs: Int,
    val skippedCategoriesCount: Int,
    val skippedMangasCount: Int,
    val initial: UpdateUpdates?,
)

/**
 * Komu (additive): slim manga metadata carried by [UpdateStatusDeltaFrame]
 * for opt-in `?mode=delta` WebSocket clients.
 */
data class UpdateMangaSummary(
    val id: Int,
    val title: String,
    val thumbnailUrl: String?,
    val sourceId: String?,
)

/**
 * Komu (additive): wire frame emitted on `/api/v1/update?mode=delta`.
 *
 * - [frameType] is `"snapshot"` (complete state for the current run/epoch,
 *   emitted on connect, on `"STATUS"`, on run/epoch change, or after a
 *   sequence gap) or `"delta"` (only titles whose status changed in this
 *   publication).
 * - [counts] carries the full per-status totals for this [sequence].
 * - [mangaStatuses] maps each [JobStatus] to its manga IDs (all IDs on
 *   `"snapshot"`, only changed IDs on `"delta"`).
 * - [mangas] carries summaries for all titles on `"snapshot"`, and only
 *   titles not yet sent to this client in the current run/epoch on `"delta"`.
 */
data class UpdateStatusDeltaFrame(
    val frameType: String,
    val running: Boolean,
    val runId: String?,
    val runState: UpdateRunState?,
    val sequence: Long,
    val serverInstanceId: String?,
    val counts: Map<JobStatus, Int>,
    val mangaStatuses: Map<JobStatus, List<Int>>,
    val mangas: List<UpdateMangaSummary>,
) {
    companion object {
        const val FRAME_SNAPSHOT = "snapshot"
        const val FRAME_DELTA = "delta"
    }
}

/**
 * Komu: a published [UpdateStatus] paired with the jobs that changed in that
 * publication and the [snapshotEpoch] marking structural changes (new run,
 * queue clear, skipped-set replacement, or removal of non-run jobs) that
 * require delta clients to resync with a full snapshot.
 */
data class UpdateStatusEmission(
    val status: UpdateStatus,
    val changedJobs: List<UpdateJob>,
    val snapshotEpoch: Long,
    /**
     * Komu: `true` for the emission that transitions a run into `CANCELLING`
     * or a terminal state (`CANCELLED`, `COMPLETED`, `FAILED`). Protected
     * transitions are never evicted by progress-frame overflow in either the
     * updater forwarder or a client's WebSocket queue.
     */
    val isProtectedTransition: Boolean =
        status.runState == UpdateRunState.CANCELLING || status.runState?.isTerminal == true,
)
