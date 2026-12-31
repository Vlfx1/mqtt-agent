package dev.mqttagent.companion.service

/**
 * 批 42 T3：最近任务隐藏同步的零写盘纯策略。
 * 只读取已持久化的开关值并幂等传递给 apply，不触碰配置存储。
 */
object RecentsExclusion {
    fun sync(readFlag: () -> Boolean, apply: (Boolean) -> Unit) {
        val exclude = runCatching { readFlag() }.getOrNull() ?: return
        runCatching { apply(exclude) }
    }
}
