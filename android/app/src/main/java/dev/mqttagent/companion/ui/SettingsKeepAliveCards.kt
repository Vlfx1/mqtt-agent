package dev.mqttagent.companion.ui

import android.graphics.Typeface
import android.view.ViewGroup
import android.widget.LinearLayout
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import com.google.android.material.button.MaterialButton
import com.google.android.material.card.MaterialCardView
import com.google.android.material.materialswitch.MaterialSwitch
import dev.mqttagent.companion.R
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.core.KeepAliveSnapshot

/**
 * 批 41 T3：GKD 四件套自检卡片（纯 UI，状态来自 T2 ServiceBridge.inspectKeepAlive）。
 * 卡片只读展示 + 一键跳转；不申请悬浮窗，不常驻任何额外权限。
 */
class SettingsKeepAliveCards(
    private val activity: AppCompatActivity,
    private val container: LinearLayout,
    private val callbacks: Callbacks,
) {

    interface Callbacks {
        fun onToggleService()
        fun onToggleAutoStart(value: Boolean)
        fun onToggleExcludeRecents(value: Boolean)
        fun onRequestNotificationPermission()
    }

    fun render() {
        val config = runCatching { AppContainer.configRepository.loadConfig() }.getOrDefault(AppConfig())
        val snapshot = runCatching { AppContainer.serviceBridge.inspectKeepAlive(activity, config) }
            .getOrDefault(
                KeepAliveSnapshot(
                    serviceRunning = false,
                    notificationsAllowed = false,
                    keepAliveChannelEnabled = false,
                    alertsChannelEnabled = false,
                    ignoringBatteryOptimizations = false,
                    accessibilityEnabled = false,
                    excludeFromRecents = config.excludeFromRecents,
                    autoStartOnBoot = config.autoStartOnBoot,
                )
            )
        container.removeAllViews()
        container.addView(serviceCard(snapshot))
        container.addView(hideCard(snapshot))
        container.addView(batteryCard(snapshot))
        container.addView(accessibilityCard(snapshot))
    }

    private fun serviceCard(snapshot: KeepAliveSnapshot): MaterialCardView {
        val (card, body) = card(
            activity.getString(R.string.keepalive_service_title),
            activity.getString(R.string.keepalive_service_desc),
        )
        body.addView(
            status(
                activity.getString(
                    R.string.keepalive_notification_format,
                    flag(snapshot.notificationsAllowed, R.string.granted, R.string.denied),
                )
            )
        )
        body.addView(
            status(
                activity.getString(
                    R.string.keepalive_service_state_format,
                    flag(snapshot.serviceRunning, R.string.service_running, R.string.service_stopped),
                )
            )
        )
        body.addView(
            button(activity.getString(if (snapshot.serviceRunning) R.string.action_stop_service else R.string.action_start_service)) {
                callbacks.onToggleService()
            }
        )
        body.addView(button(activity.getString(R.string.action_request_notification_permission)) {
            callbacks.onRequestNotificationPermission()
        })
        body.addView(button(activity.getString(R.string.action_notification_settings)) {
            runCatching { AppContainer.serviceBridge.openNotificationSettings(activity) }
        })
        body.addView(toggle(activity.getString(R.string.label_auto_start), snapshot.autoStartOnBoot) {
            callbacks.onToggleAutoStart(it)
        })
        return card
    }

    private fun hideCard(snapshot: KeepAliveSnapshot): MaterialCardView {
        val (card, body) = card(
            activity.getString(R.string.keepalive_hide_title),
            activity.getString(R.string.keepalive_hide_desc),
        )
        body.addView(
            status(
                activity.getString(
                    R.string.keepalive_channel_format,
                    flag(snapshot.keepAliveChannelEnabled, R.string.enabled, R.string.disabled),
                )
            )
        )
        body.addView(button(activity.getString(R.string.action_keepalive_channel_settings)) {
            runCatching { AppContainer.serviceBridge.openKeepAliveChannelSettings(activity) }
        })
        body.addView(toggle(activity.getString(R.string.label_exclude_recents), snapshot.excludeFromRecents) {
            callbacks.onToggleExcludeRecents(it)
        })
        return card
    }

    private fun batteryCard(snapshot: KeepAliveSnapshot): MaterialCardView {
        val (card, body) = card(
            activity.getString(R.string.keepalive_battery_title),
            activity.getString(R.string.keepalive_battery_desc),
        )
        body.addView(
            status(
                activity.getString(
                    R.string.keepalive_battery_format,
                    flag(
                        snapshot.ignoringBatteryOptimizations,
                        R.string.ignoring_battery,
                        R.string.not_ignoring_battery,
                    ),
                )
            )
        )
        body.addView(button(activity.getString(R.string.action_battery_settings)) {
            runCatching { AppContainer.serviceBridge.openBatteryWhitelistSettings(activity) }
        })
        body.addView(button(activity.getString(R.string.action_app_details)) {
            runCatching { AppContainer.serviceBridge.openAppDetailsSettings(activity) }
        })
        return card
    }

    private fun accessibilityCard(snapshot: KeepAliveSnapshot): MaterialCardView {
        val (card, body) = card(
            activity.getString(R.string.keepalive_access_title),
            activity.getString(R.string.keepalive_access_desc),
        )
        body.addView(
            status(
                activity.getString(
                    R.string.keepalive_access_format,
                    flag(snapshot.accessibilityEnabled, R.string.accessibility_on, R.string.accessibility_off),
                )
            )
        )
        body.addView(button(activity.getString(R.string.action_accessibility_settings)) {
            runCatching { AppContainer.serviceBridge.openAccessibilitySettings(activity) }
        })
        body.addView(hint("⚠ " + activity.getString(R.string.keepalive_sideload_hint)))
        return card
    }

    private fun card(title: String, desc: String): Pair<MaterialCardView, LinearLayout> {
        val card = MaterialCardView(activity).apply {
            layoutParams = LinearLayout.LayoutParams(
                ViewGroup.LayoutParams.MATCH_PARENT,
                ViewGroup.LayoutParams.WRAP_CONTENT,
            ).apply { topMargin = dp(12) }
            radius = dp(16).toFloat()
        }
        val body = LinearLayout(activity).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(dp(16), dp(16), dp(16), dp(16))
        }
        card.addView(body)
        body.addView(TextView(activity).apply {
            text = title
            textSize = 16f
            setTypeface(typeface, Typeface.BOLD)
        })
        body.addView(TextView(activity).apply {
            text = desc
            textSize = 13f
            setPadding(0, dp(4), 0, 0)
        })
        return card to body
    }

    private fun status(text: String): TextView = TextView(activity).apply {
        this.text = text
        textSize = 14f
        setPadding(0, dp(10), 0, 0)
    }

    private fun hint(text: String): TextView = TextView(activity).apply {
        this.text = text
        textSize = 12.5f
        setPadding(0, dp(10), 0, 0)
    }

    private fun button(text: String, action: () -> Unit): MaterialButton =
        MaterialButton(activity).apply {
            this.text = text
            layoutParams = LinearLayout.LayoutParams(
                ViewGroup.LayoutParams.MATCH_PARENT,
                ViewGroup.LayoutParams.WRAP_CONTENT,
            ).apply { topMargin = dp(8) }
            setOnClickListener { action() }
        }

    private fun toggle(text: String, checked: Boolean, onChange: (Boolean) -> Unit): MaterialSwitch =
        MaterialSwitch(activity).apply {
            this.text = text
            isChecked = checked
            layoutParams = LinearLayout.LayoutParams(
                ViewGroup.LayoutParams.MATCH_PARENT,
                ViewGroup.LayoutParams.WRAP_CONTENT,
            ).apply { topMargin = dp(8) }
            setOnCheckedChangeListener { _, value -> onChange(value) }
        }

    private fun flag(value: Boolean, whenTrue: Int, whenFalse: Int): String =
        activity.getString(if (value) whenTrue else whenFalse)

    private fun dp(value: Int): Int =
        (value * activity.resources.displayMetrics.density).toInt()
}
