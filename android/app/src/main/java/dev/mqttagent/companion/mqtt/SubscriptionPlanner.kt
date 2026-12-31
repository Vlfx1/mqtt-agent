package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.security.Redactor
import org.eclipse.paho.mqttv5.common.MqttException

/** 最小订阅 seam：便于纯 JVM 单测注入 SUBACK 拒绝（无 Mockito）。生产实现委托 Paho subscribe。 */
fun interface TopicSubscribeSeam {
    fun subscribe(topic: String, qos: Int)
}

data class SubscriptionTarget(
    val topic: String,
    val originInstance: String,
    val legacyV1: Boolean,
    val isCore: Boolean,
)

data class SubscriptionSummary(
    val attemptedTopics: List<String>,
    val succeededTopics: List<String>,
    val failedReasonCodes: Map<String, Int>,
    val coreSucceeded: Int,
    val online: Boolean,
) {
    val hasFailures: Boolean
        get() = failedReasonCodes.isNotEmpty()
}

/**
 * IN-13 / D-6=A 过渡双订计划与逐条 SUBACK 容错执行器（纯 JVM）：
 * - `allowedOrigins` 非空：按允许 origin 白名单逐源构造 `v2/<origin>/<ns_enc>/tasks/<seat>/inbox`
 *   与 `.../groups/+/messages`；
 * - `allowedOrigins` 空白名单（默认）：origin 段改为单层通配 `+`（`v2/+/<ns_enc>/...`），
 *   ns 与 seat 仍严格限定，绝不产出 `v2/#`；
 * - `dualSubscribeLegacyV1`（默认 true）开启时同时包含 1.x 订阅，关闭后仅保留 `v2/` 稳态订阅；
 * - 逐条独立 try/catch：单条 SUBACK 0x80/0x87（或其它订阅异常）仅禁用该过滤并记录诊断，
 *   绝不抛出中断循环，绝不调用任何断链接口；≥1 条核心（inbox）订阅成功即 online。
 */
object SubscriptionPlanner {

    fun isAclDenied(reasonCode: Int): Boolean = reasonCode == 0x80 || reasonCode == 0x87

    fun targets(config: AppConfig): List<SubscriptionTarget> {
        val out = ArrayList<SubscriptionTarget>()
        val ns = config.listenNamespace
        val seat = config.listenAgentId
        val v2SupportedNs = V2Topics.isValidNamespace(ns) && config.listenAgentId.isNotBlank()
        if (v2SupportedNs) {
            if (V2Topics.wildcardOriginEnabled(config.allowedOrigins)) {
                out.add(
                    SubscriptionTarget(
                        topic = V2Topics.wildcardOriginInboxFilter(ns, seat),
                        originInstance = V2Topics.WILDCARD_ORIGIN,
                        legacyV1 = false,
                        isCore = true,
                    ),
                )
                if (config.watchGroups) {
                    out.add(
                        SubscriptionTarget(
                            topic = V2Topics.wildcardOriginGroupFilter(ns),
                            originInstance = V2Topics.WILDCARD_ORIGIN,
                            legacyV1 = false,
                            isCore = false,
                        ),
                    )
                }
            } else {
                val origins = V2Topics.allowedOriginWhitelist(config.instanceId, config.allowedOrigins)
                for (origin in origins) {
                    out.add(
                        SubscriptionTarget(
                            topic = V2Topics.inboxTopic(origin, ns, seat),
                            originInstance = origin,
                            legacyV1 = false,
                            isCore = true,
                        ),
                    )
                    if (config.watchGroups) {
                        out.add(
                            SubscriptionTarget(
                                topic = V2Topics.groupTopicFilter(origin, ns),
                                originInstance = origin,
                                legacyV1 = false,
                                isCore = false,
                            ),
                        )
                    }
                }
            }
        }
        if (config.dualSubscribeLegacyV1) {
            out.add(
                SubscriptionTarget(
                    topic = "$ns/tasks/$seat/inbox",
                    originInstance = config.instanceId,
                    legacyV1 = true,
                    isCore = true,
                ),
            )
            if (config.watchGroups) {
                out.add(
                    SubscriptionTarget(
                        topic = "$ns/groups/+/messages",
                        originInstance = config.instanceId,
                        legacyV1 = true,
                        isCore = false,
                    ),
                )
            }
        }
        return out.distinctBy { it.topic }
    }

    /** 逐条执行订阅；任何单条异常只记入 failedReasonCodes 并继续剩余 topic。 */
    fun run(
        targets: List<SubscriptionTarget>,
        seam: TopicSubscribeSeam,
        onDiagnostic: (SubscriptionTarget, Int, String) -> Unit = { _, _, _ -> },
    ): SubscriptionSummary {
        val attempted = ArrayList<String>()
        val succeeded = ArrayList<String>()
        val failed = LinkedHashMap<String, Int>()
        for (target in targets) {
            attempted.add(target.topic)
            try {
                seam.subscribe(target.topic, 1)
                succeeded.add(target.topic)
            } catch (t: Exception) {
                val rc = (t as? MqttException)?.reasonCode ?: -1
                failed[target.topic] = rc
                runCatching { onDiagnostic(target, rc, Redactor.throwable(t)) }
            }
        }
        val okSet = succeeded.toHashSet()
        val coreSucceeded = targets.count { it.isCore && it.topic in okSet }
        return SubscriptionSummary(
            attemptedTopics = attempted,
            succeededTopics = succeeded,
            failedReasonCodes = failed,
            coreSucceeded = coreSucceeded,
            online = coreSucceeded >= 1,
        )
    }
}

/**
 * 核心 inbox 全被拒后的有界退避重订策略（P1-7，纯 JVM）：
 * - 指数退避间隔封顶 `maxDelayMs`，最多尝试 `maxAttempts` 次（次数与间隔双重有界）；
 * - `pending` 占位去重保证同一时刻最多一个重订定时器在途，绝不叠加形成热循环；
 * - 核心订阅恢复 online 后调用 `reset()` 清零退避计数。
 */
internal class SubscriptionRetryPolicy(
    private val maxAttempts: Int = 12,
    private val initialDelayMs: Long = 1_000L,
    private val maxDelayMs: Long = 30_000L,
) {
    private val lock = Any()
    private var attempts = 0
    private var pending = false

    init {
        require(maxAttempts >= 1) { "maxAttempts 必须 >= 1" }
        require(initialDelayMs >= 1L) { "initialDelayMs 必须 >= 1" }
        require(maxDelayMs >= initialDelayMs) { "maxDelayMs 不得小于 initialDelayMs" }
    }

    val currentAttempts: Int get() = synchronized(lock) { attempts }
    val isPending: Boolean get() = synchronized(lock) { pending }

    /** 申请一次有界退避调度：返回延迟毫秒并占住 pending 位；已有在途或达上限返回 null。 */
    fun scheduleNext(): Long? = synchronized(lock) {
        if (pending || attempts >= maxAttempts) return null
        attempts += 1
        pending = true
        val shift = (attempts - 1).coerceAtMost(10)
        minOf(maxDelayMs, initialDelayMs * (1L shl shift))
    }

    /** 定时器到期开始执行本次重订：释放 pending 占位（保留退避计数）。 */
    fun onAttemptStart() = synchronized(lock) {
        pending = false
    }

    fun reset() = synchronized(lock) {
        attempts = 0
        pending = false
    }
}
