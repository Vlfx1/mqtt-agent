package dev.mqttagent.companion

import android.app.Activity
import android.app.Application
import android.os.Bundle
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.service.RecentsExclusion

/**
 * 批 41 T3：极薄 Application 壳。
 * 只做三件事：初始化依赖容器、确保双通知通道存在、在配置完整且允许运行时安全拉起保活服务。
 * 批 42 T3：注册 ActivityLifecycleCallbacks，在 resumed/paused 时按持久化开关
 * 零写盘幂等重施 excludeFromRecents（修复从桌面/通知重开 App 后最近任务露脸）。
 */
class CompanionApp : Application() {

    override fun onCreate() {
        super.onCreate()
        AppContainer.init(this)
        registerActivityLifecycleCallbacks(recentsCallbacks)
        runCatching { AppContainer.notificationDispatcher.ensureChannels(this) }
        val config = runCatching { AppContainer.configRepository.loadConfig() }.getOrNull() ?: return
        runCatching { AppContainer.configRepository.ensureClientId() }
        if (config.isConfigured && config.serviceEnabled) {
            runCatching { AppContainer.serviceBridge.startService(this) }
        }
    }

    private val recentsCallbacks = object : ActivityLifecycleCallbacks {
        override fun onActivityResumed(activity: Activity) = syncRecents(activity)

        override fun onActivityPaused(activity: Activity) = syncRecents(activity)

        private fun syncRecents(activity: Activity) {
            RecentsExclusion.sync(
                readFlag = { AppContainer.configRepository.loadConfig().excludeFromRecents },
                apply = { exclude ->
                    AppContainer.serviceBridge.applyExcludeFromRecents(
                        activity.applicationContext, exclude,
                    )
                },
            )
        }

        override fun onActivityCreated(activity: Activity, savedInstanceState: Bundle?) = Unit

        override fun onActivityStarted(activity: Activity) = Unit

        override fun onActivityStopped(activity: Activity) = Unit

        override fun onActivitySaveInstanceState(activity: Activity, outState: Bundle) = Unit

        override fun onActivityDestroyed(activity: Activity) = Unit
    }
}
