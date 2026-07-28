package org.traccar.client

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.StateFlow
import org.koin.core.module.Module
import org.koin.dsl.module

internal fun coreModule(): Module = module {
    single { ConfigStore(get()) }
    single<PositionQueue> { DatabaseQueue(get()) }
    single<Flow<Position>> { get<LocationSource>().positions }
    single<StateFlow<State>> { get<StateStore>().state }
    single { ComponentCoroutineScope() }

    // Hot stream of every accepted position; shared by the engine (producer),
    // the tracker (producer for one-off requests) and the host (consumer).
    single { MutableSharedFlow<Position>(extraBufferCapacity = 64) }

    single { LocationFilter(get(), get()) }

    single {
        TrackerEngine(
            stateStore = get(),
            queue = get(),
            locationSource = get(),
            signalSources = get(),
            processors = listOf(get<LocationFilter>(), get()),
            positionsEmitter = get(),
            scope = get(),
        )
    }

    single {
        Tracker(
            config = get(),
            stateStore = get(),
            locationSource = get(),
            batteryProcessor = get(),
            queue = get(),
            positionsEmitter = get(),
            componentScope = get(),
        )
    }
}

internal expect fun platformModule(): Module
