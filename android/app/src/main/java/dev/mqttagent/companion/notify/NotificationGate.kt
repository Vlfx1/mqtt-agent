package dev.mqttagent.companion.notify

import android.app.NotificationManager

/**
 * M-09（批 44 T3）：通知可用性判定与暂停/恢复状态机的纯逻辑，JVM 单测可覆盖。
 * 判定 fail-closed：应用通知关闭或 CHANNEL_ALERTS 缺失/被关（IMPORTANCE_NONE）均不可投递。
 */
internal object NotificationGate {
    const val PAUSE_REASON =
        "通知权限或提醒通道已关闭，已暂停提醒收信（开启后返回本页自动恢复）"

    fun canDeliver(
        appNotificationsEnabled: Boolean,
        channelImportance: Int?,
    ): Boolean = appNotificationsEnabled &&
        channelImportance != null &&
        channelImportance != NotificationManager.IMPORTANCE_NONE
}

/**
 * M-09 暂停状态机：仅 ACTIVE→PAUSED 首次跃迁触发断开；暂停期间禁止自动重连；
 * 恢复仅由外部显式探测（canDeliver 由 false→true）触发，避免重连死循环。
 */
internal class NotificationPauseGate {
    enum class State { ACTIVE, PAUSED }

    @Volatile
    var state: State = State.ACTIVE
        private set

    fun isPaused(): Boolean = state == State.PAUSED

    /** 返回 true 仅表示 ACTIVE→PAUSED 的首次跃迁。 */
    @Synchronized
    fun onDeliveryResult(delivered: Boolean): Boolean {
        if (delivered) return false
        val wasActive = state == State.ACTIVE
        state = State.PAUSED
        return wasActive
    }

    /** 暂停态下探测到通知恢复可投递时返回 true 并转 ACTIVE；其余情形 false。 */
    @Synchronized
    fun onResumeProbe(canDeliver: Boolean): Boolean {
        if (state == State.PAUSED && canDeliver) {
            state = State.ACTIVE
            return true
        }
        return false
    }

    @Synchronized
    fun reset() {
        state = State.ACTIVE
    }
}
