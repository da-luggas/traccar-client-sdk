package org.traccar.client

import kotlinx.serialization.Serializable

/**
 * Tracker configuration.
 *
 * This fork does **not** upload anywhere. [serverUrl] and [deviceId] are kept
 * only for API compatibility and are ignored by the engine. Captured positions
 * are written to a local durable buffer (SQLDelight) and exposed to the host
 * application through a position stream and query API (see [Tracker]).
 */
@Serializable
data class Config(
    val location: LocationConfig = LocationConfig(),
    val wakeLock: Boolean = false,
    val preferPlatformProviders: Boolean = false,
    val notification: NotificationConfig = NotificationConfig(),
    val serverUrl: String? = null,
    val deviceId: String? = null,
)

@Serializable
data class NotificationConfig(
    val text: String = "Location tracking",
)

@Serializable
data class LocationConfig(
    val accuracy: Accuracy = Accuracy.MEDIUM,
    val distanceMeters: Int = 75,
    val intervalSeconds: Int = 300,
    val angleDegrees: Int = 0,
    val stopDetection: Boolean = true,
    val stopTimeoutSeconds: Int = 60,
    val stationaryRadiusMeters: Int = 100,
    val heartbeatIntervalSeconds: Int = 0,
)

@Serializable
enum class Accuracy {
    HIGHEST,
    HIGH,
    MEDIUM,
    LOW,
}

val LocationConfig.effective: LocationConfig
    get() = when {
        accuracy == Accuracy.HIGHEST -> copy(distanceMeters = 0, intervalSeconds = 0)
        distanceMeters > 0 -> copy(intervalSeconds = 0)
        else -> this
    }
