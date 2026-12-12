package suwayomi.tachidesk.manga.impl.update

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.map
import suwayomi.tachidesk.manga.model.dataclass.CategoryDataClass
import suwayomi.tachidesk.manga.model.dataclass.MangaDataClass

interface IUpdater {
    fun getLastUpdateTimestamp(): Long

    fun deleteLastAutomatedUpdateTimestamp()

    fun addCategoriesToUpdateQueue(
        categories: List<CategoryDataClass>,
        clear: Boolean?,
        forceAll: Boolean,
    )

    /**
     * Komu: starts a library update like [addCategoriesToUpdateQueue] and
     * returns its run identity, which every status of that run carries
     * ([UpdateStatus.runId]).
     */
    fun startLibraryUpdate(
        categories: List<CategoryDataClass>,
        clear: Boolean?,
        forceAll: Boolean,
    ): String {
        addCategoriesToUpdateQueue(categories, clear, forceAll)
        return ""
    }

    fun addMangasToQueue(mangas: List<MangaDataClass>)

    @Deprecated("Replaced with updates", replaceWith = ReplaceWith("updates"))
    val status: Flow<UpdateStatus>

    val updates: Flow<UpdateUpdates>

    val statusDeprecated: StateFlow<UpdateStatus>

    /**
     * Komu: status publications paired with per-publication changed jobs and
     * structural snapshot epoch, subscribed before the opening snapshot is read.
     */
    @Suppress("DEPRECATION")
    val statusEmissions: Flow<UpdateStatusEmission>
        get() = status.map { UpdateStatusEmission(it, emptyList(), snapshotEpoch = it.sequence) }

    /**
     * Komu: atomically registers [listener] for every subsequent status
     * publication and returns the opening snapshot paired with an unsubscribe
     * handle. Listeners run inside the updater's publication ordering point and
     * must be non-blocking.
     */
    fun subscribeStatusEmissions(
        listener: (UpdateStatusEmission) -> Unit,
    ): Pair<UpdateStatusEmission, () -> Unit> = currentStatusEmission() to {}

    /**
     * Komu: invokes [deliver] with the latest published snapshot at the exact
     * same ordering point as status publications, so a `STATUS` response is
     * strictly ordered against all earlier and later emissions.
     */
    fun captureStatusForListener(deliver: (UpdateStatusEmission) -> Unit) {
        deliver(currentStatusEmission())
    }

    /** Komu: the latest published [UpdateStatusEmission]. */
    fun currentStatusEmission(): UpdateStatusEmission =
        UpdateStatusEmission(statusDeprecated.value, emptyList(), snapshotEpoch = statusDeprecated.value.sequence)

    fun reset()

    /**
     * Komu: stops the current library update like [reset], or only run
     * [runId] while it is current, and reports the run and state it leaves.
     */
    fun stopLibraryUpdate(runId: String?): LibraryUpdateStopped {
        reset()
        return LibraryUpdateStopped(null, null)
    }

    fun getStatus(): UpdateUpdates
}
