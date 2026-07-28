package org.traccar.client

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.IO
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.koin.core.Koin
import org.koin.dsl.koinApplication

/**
 * The recording engine. This fork exposes captured positions locally instead of
 * uploading them:
 *  - [positions] is a hot stream of every accepted position (collect via
 *    [watchPositions]).
 *  - [getPositions] reads the full durable buffer; [clearPositions] empties it
 *    (call between trips).
 *  - [getLastPosition] is the most recent accepted fix.
 *
 * The native capture pipeline (location sources, foreground service, stop
 * detection, battery handling) is unchanged.
 */
class Tracker internal constructor(
    val config: Config,
    private val stateStore: StateStore,
    private val locationSource: LocationSource,
    private val batteryProcessor: PositionProcessor,
    private val queue: PositionQueue,
    private val positionsEmitter: MutableSharedFlow<Position>,
    private val componentScope: ComponentCoroutineScope,
) {
    val state: StateFlow<State> = stateStore.state

    /** Hot stream of accepted positions. Collect through [watchPositions]. */
    val positions: SharedFlow<Position> = positionsEmitter.asSharedFlow()

    suspend fun start() = sharedMutex.withLock {
        Log.log("Tracker start")
        stateStore.update { it.copy(enabled = true) }
    }

    suspend fun stop() = sharedMutex.withLock {
        Log.log("Tracker stop")
        stateStore.update { it.copy(enabled = false, paused = false) }
    }

    /**
     * Captures a single fix and stores/emits it. Resolves with whether a fix
     * was obtained. Works independently of [start] / [stop].
     */
    suspend fun requestPosition(alarm: String? = null): Boolean {
        Log.log("Position requested${alarm?.let { " alarm=$it" } ?: ""}")
        val raw = locationSource.fetchOnce() ?: run {
            Log.log("Position request: no fix")
            return false
        }
        Log.log("Position fetched ${raw.latitude},${raw.longitude}")
        val processed = batteryProcessor.process(raw)?.copy(alarm = alarm) ?: return false
        queue.enqueue(processed)
        positionsEmitter.emit(processed)
        return true
    }

    /** Most recent accepted fix. */
    suspend fun getLastPosition(): Position? = state.value.lastAcceptedLocation

    /** All positions currently held in the durable buffer, oldest first. */
    suspend fun getPositions(): List<Position> = queue.selectAll()

    /** Empties the durable position buffer. Call between trips. */
    suspend fun clearPositions() = queue.clear()

    suspend fun getLogs(): List<LogEntry> = Log.store?.all() ?: emptyList()

    suspend fun clearLogs() = Log.store?.clear()

    suspend fun updateConfig(newConfig: Config): Tracker = sharedMutex.withLock {
        componentScope.coroutineContext.job.cancelAndJoin()
        watcherJob = null
        sharedTrackerInstance = null
        bootstrap(newConfig)
    }

    /**
     * Streams every accepted position to [onPosition] for the lifetime of this
     * tracker instance. Safe to call repeatedly; the previous collector is
     * cancelled. The pipeline only emits while tracking is enabled, so no events
     * arrive while stopped. After [updateConfig] the tracker is rebuilt, so the
     * host must re-register.
     *
     * Provided as a callback seam so iOS (Kotlin/Native) and Android can consume
     * the flow identically without bridging kotlinx.coroutines directly.
     */
    fun watchPositions(onPosition: (Position) -> Unit) {
        watcherJob?.cancel()
        watcherJob = componentScope.launch { positionsEmitter.collect { onPosition(it) } }
    }

    private var watcherJob: Job? = null
}

private val sharedMutex = Mutex()
private var sharedTrackerInstance: Tracker? = null

suspend fun sharedTracker(): Tracker? = sharedMutex.withLock {
    sharedTrackerInstance?.let { return@withLock it }
    val koin = openKoin()
    val persisted = koin.get<ConfigStore>().load() ?: return@withLock null
    install(koin, persisted)
}

suspend fun sharedTracker(config: Config): Tracker = sharedMutex.withLock {
    sharedTrackerInstance?.let { return@withLock it }
    bootstrap(config)
}

private suspend fun bootstrap(config: Config): Tracker {
    val koin = openKoin()
    koin.get<ConfigStore>().save(config)
    return install(koin, config)
}

private suspend fun openKoin() = withContext(Dispatchers.IO) {
    val koin = koinApplication { modules(coreModule(), platformModule()) }.koin
    Log.store = LogStore(koin.get())
    koin
}

private suspend fun install(koin: Koin, config: Config): Tracker {
    val stateStore = StateStore.create(koin.get())
    koin.declare(stateStore)
    koin.declare(config)
    if (!config.location.stopDetection) {
        stateStore.update { it.copy(paused = false) }
    }
    koin.get<TrackerEngine>()
    return koin.get<Tracker>().also { sharedTrackerInstance = it }
}
