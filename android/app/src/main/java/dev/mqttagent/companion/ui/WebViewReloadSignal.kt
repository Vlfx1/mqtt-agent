package dev.mqttagent.companion.ui

import java.util.concurrent.atomic.AtomicReference

data class ReloadRequest(val seq: Long, val clearCache: Boolean)

private data class ReloadState(
    val sequence: Long,
    val clearCachePending: Boolean,
    val consumedSeq: Long,
)

/**
 * 批 41 T3 修复 P1-2：同进程轻信号。
 * SettingsActivity 全屏时 MainActivity 已 onStop，广播会丢；改用内存序号。
 * 批 42 T3：已消费序号提升为进程级状态，consumePending() 用 CAS 幂等消费，
 * Activity 被系统回收重建也不会吞掉挂起 reload，且不会重复消费。
 */
class ReloadSignal {
    private val state = AtomicReference(ReloadState(0L, false, 0L))

    fun requestReload(clearCache: Boolean = true) {
        while (true) {
            val current = state.get()
            val next = current.copy(
                sequence = current.sequence + 1,
                clearCachePending = current.clearCachePending || clearCache,
            )
            if (state.compareAndSet(current, next)) return
        }
    }

    /** 进程级幂等消费：跨 Activity 实例只交付一次挂起请求。 */
    fun consumePending(): ReloadRequest? {
        while (true) {
            val current = state.get()
            if (current.sequence <= current.consumedSeq) return null
            val next = current.copy(
                clearCachePending = false,
                consumedSeq = current.sequence,
            )
            if (state.compareAndSet(current, next)) {
                return ReloadRequest(current.sequence, current.clearCachePending)
            }
        }
    }

    /** 兼容既有按实例序号消费接口。 */
    @Deprecated("Use consumePending()")
    fun consume(appliedSeq: Long): ReloadRequest? {
        while (true) {
            val current = state.get()
            if (current.sequence <= appliedSeq) return null
            val next = current.copy(
                clearCachePending = false,
                consumedSeq = maxOf(current.consumedSeq, current.sequence),
            )
            if (state.compareAndSet(current, next)) {
                return ReloadRequest(current.sequence, current.clearCachePending)
            }
        }
    }

    @Deprecated("Use consumePending()")
    fun currentSeq(): Long = state.get().sequence
}

object WebViewReloadSignal {
    private val signal = ReloadSignal()

    fun requestReload(clearCache: Boolean = true) = signal.requestReload(clearCache)

    fun consumePending(): ReloadRequest? = signal.consumePending()

    @Deprecated("Use consumePending()")
    fun consume(appliedSeq: Long): ReloadRequest? = signal.consume(appliedSeq)

    @Deprecated("Use consumePending()")
    fun currentSeq(): Long = signal.currentSeq()
}
