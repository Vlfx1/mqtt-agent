package dev.mqttagent.companion.service

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.os.Handler
import android.os.Looper

/**
 * T2 network watcher (spec §三 T2-2).
 *
 * Only a validated network triggers a reconnect, and a 400 ms debounce collapses
 * the capability-change burst that some ROMs emit during Wi-Fi/cellular handover.
 */
class NetworkWatcher(
    context: Context,
    private val onNetworkValidated: () -> Unit,
    private val onNetworkLost: () -> Unit,
) {
    private val connectivityManager: ConnectivityManager? =
        context.applicationContext.getSystemService(ConnectivityManager::class.java)
    private val mainHandler = Handler(Looper.getMainLooper())
    private var registered = false

    private val debounceRunnable = Runnable { onNetworkValidated() }

    private val callback = object : ConnectivityManager.NetworkCallback() {
        override fun onCapabilitiesChanged(
            network: Network,
            networkCapabilities: NetworkCapabilities,
        ) {
            if (hasValidatedInternet(networkCapabilities)) {
                mainHandler.removeCallbacks(debounceRunnable)
                mainHandler.postDelayed(debounceRunnable, DEBOUNCE_MS)
            }
        }

        override fun onLost(network: Network) {
            mainHandler.removeCallbacks(debounceRunnable)
            val activeNetwork = connectivityManager?.activeNetwork
            val activeCapabilities =
                activeNetwork?.let { connectivityManager.getNetworkCapabilities(it) }
            if (activeCapabilities == null || !hasValidatedInternet(activeCapabilities)) {
                onNetworkLost()
            }
        }
    }

    fun start() {
        if (registered) return
        val manager = connectivityManager ?: return
        try {
            manager.registerDefaultNetworkCallback(callback)
            registered = true
        } catch (_: SecurityException) {
            // ACCESS_NETWORK_STATE revoked: keep the service alive without callbacks.
        } catch (_: RuntimeException) {
            // ROM-specific registry failure: MQTT backoff remains the fallback.
        }
    }

    fun stop() {
        if (!registered) return
        registered = false
        mainHandler.removeCallbacks(debounceRunnable)
        try {
            connectivityManager?.unregisterNetworkCallback(callback)
        } catch (_: RuntimeException) {
            // Callback already gone; nothing else to release.
        }
    }

    companion object {
        const val DEBOUNCE_MS = 400L

        fun hasValidatedInternet(capabilities: NetworkCapabilities): Boolean =
            capabilities.hasCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET) &&
                capabilities.hasCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED)
    }
}
