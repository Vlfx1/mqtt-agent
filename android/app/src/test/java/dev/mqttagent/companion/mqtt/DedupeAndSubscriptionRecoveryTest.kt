package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.AlertSink
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.ConnPhase
import dev.mqttagent.companion.core.ConnectionStatus
import dev.mqttagent.companion.core.InstanceConfig
import dev.mqttagent.companion.core.MqttObserverEngine
import dev.mqttagent.companion.notify.NotificationPauseGate
import dev.mqttagent.companion.security.ConfigStore
import dev.mqttagent.companion.security.FakeSecretKeyProvider
import dev.mqttagent.companion.security.KeystoreCrypto
import dev.mqttagent.companion.security.MemoryFileStore
import dev.mqttagent.companion.security.MemoryKeyValueStore
import org.eclipse.paho.mqttv5.common.MqttException
import org.eclipse.paho.mqttv5.common.MqttMessage
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File
import java.util.Collections
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** 批 64 T3 S3 返工回归：P1-1 共享去重/精准回滚、P1-7 有界重订、P2-4 状态总线归属、P2-6 停止清暂停。 */
class DedupeAndSubscriptionRecoveryTest {

    private class MemDedupePersistence : DedupePersistence {
        @Volatile
        var saved: List<String> = emptyList()
        @Volatile
        var failSave: Boolean = false

        override fun load(): List<String> = saved

        override fun save(ids: List<String>): Boolean {
            if (failSave) return false
            synchronized(this) {
                saved = ids.toList()
            }
            return true
        }
    }

    private class HookChild : MqttObserverEngine, ChildMqttSessionHooks {
        var sink: AlertSink? = null
        var running = false
        var starts = 0
        var stops = 0
        var receivedDedupe: DedupeStore? = null
        var directBusFlag: Boolean = true

        override fun setSharedDedupeStore(store: DedupeStore) {
            receivedDedupe = store
        }

        override fun setDirectStatusBusEnabled(enabled: Boolean) {
            directBusFlag = enabled
        }

        override fun start(config: AppConfig, sink: AlertSink) {
            starts++
            this.sink = sink
            running = true
        }

        override fun stop() {
            stops++
            running = false
        }

        override fun onNetworkAvailable() = Unit
        override fun onNetworkLost() = Unit
        override fun isRunning(): Boolean = running
    }

    private fun newConfigStore() = ConfigStore(
        MemoryKeyValueStore(), MemoryFileStore(), KeystoreCrypto(FakeSecretKeyProvider()),
    )

    private fun multiCfg(active: String) = AppConfig(
        serverOrigin = "https://$active.example",
        mqttUsername = "user-$active",
        instanceId = active,
        activeInstanceId = active,
        instances = listOf(
            InstanceConfig(instanceId = "inst-a", serverOrigin = "https://inst-a.example", mqttUsername = "ua"),
            InstanceConfig(instanceId = "inst-b", serverOrigin = "https://inst-b.example", mqttUsername = "ub"),
        ),
    )

    @Test
    fun engineInjectsSingleSharedDedupeStoreIntoChildrenAndRealClient() {
        val store = newConfigStore()
        val persistence = MemDedupePersistence()
        val shared = DedupeStore(persistence, 500)
        val realChild = ReadOnlyMqttClient(store.forInstance("inst-a"), DedupeStore(MemDedupePersistence()))
        val fakeA = HookChild()
        val fakeB = HookChild()
        // HookChildren record hook fan-out; real client field swap verified below.
        val hooksMap = mapOf<String, MqttObserverEngine>("inst-a" to fakeA, "inst-b" to fakeB)
        val engine = MultiInstanceMqttEngine(store) { p -> hooksMap.getValue(p.instanceId) }
        engine.bindSharedDedupeStore(shared)
        engine.start(multiCfg("inst-a"), quietSink())
        assertSame("两个子连接必须注入同一个共享 DedupeStore", shared, fakeA.receivedDedupe)
        assertSame(shared, fakeB.receivedDedupe)
        assertFalse(fakeA.directBusFlag)
        assertFalse(fakeB.directBusFlag)

        // Verify real ReadOnlyMqttClient swaps its internal dedupe reference on hook injection.
        (realChild as ChildMqttSessionHooks).setSharedDedupeStore(shared)
        assertSame(shared, readDedupeField(realChild))
        engine.stop()
    }

    @Test
    fun sameMsgIdDifferentOriginsPersistAcrossReopen() {
        val persistence = MemDedupePersistence()
        val first = DedupeStore(persistence, 500)
        assertTrue(first.recordIfNew("m-shared", "inst-a"))
        assertTrue(first.recordIfNew("m-shared", "inst-b"))
        assertTrue(persistence.saved.contains("inst-a:m-shared"))
        assertTrue(persistence.saved.contains("inst-b:m-shared"))

        val reopened = DedupeStore(persistence, 500)
        assertTrue(reopened.contains("m-shared", "inst-a"))
        assertTrue(reopened.contains("m-shared", "inst-b"))
        assertFalse("重启后同 origin 同 msgId 仍须去重", reopened.recordIfNew("m-shared", "inst-a"))
        assertFalse(reopened.recordIfNew("m-shared", "inst-b"))
        assertTrue("另一 origin 同 msgId 可共存", reopened.recordIfNew("m-shared", "inst-c"))
    }

    @Test
    fun preciseForgetOnlyRemovesTargetOriginAndLegacyOverloadKept() {
        val persistence = MemDedupePersistence()
        val store = DedupeStore(persistence, 500)
        store.recordIfNew("m1", "inst-a")
        store.recordIfNew("m1", "inst-b")
        assertTrue(store.forget("m1", "inst-a"))
        assertFalse(store.contains("m1", "inst-a"))
        assertTrue("A 回滚/删除不得误删 B 的同 msgId 键", store.contains("m1", "inst-b"))
        val reopened = DedupeStore(persistence, 500)
        assertFalse(reopened.contains("m1", "inst-a"))
        assertTrue(reopened.contains("m1", "inst-b"))

        // 单参旧重载兼容保留
        store.recordIfNew("bare-1")
        assertTrue(store.forget("bare-1"))
        assertFalse(store.contains("bare-1"))
        assertTrue(store.contains("m1", "inst-b"))
    }

    @Test
    fun dedupeSaveFailureRollsBackMemoryConsistently() {
        val persistence = MemDedupePersistence()
        val store = DedupeStore(persistence, 500)
        store.recordIfNew("ok", "inst-a")
        persistence.failSave = true
        assertFalse(store.recordIfNew("fail-new", "inst-a"))
        assertFalse(store.contains("fail-new", "inst-a"))
        assertFalse("持久化失败时 forget 返回 false", store.forget("ok", "inst-a"))
        assertTrue("持久化失败时内存键必须回滚保留", store.contains("ok", "inst-a"))
        assertEquals(1, store.size())
    }

    @Test
    fun concurrentWritersOnSharedStoreLoseNoKeysToDisk() {
        val persistence = MemDedupePersistence()
        val shared = DedupeStore(persistence, 1000)
        val threads = 6
        val perThread = 150
        val pool = Executors.newFixedThreadPool(threads)
        val startLatch = CountDownLatch(1)
        val results = Collections.synchronizedList(mutableListOf<Boolean>())
        try {
            for (t in 0 until threads) {
                pool.submit {
                    startLatch.await(5, TimeUnit.SECONDS)
                    for (i in 0 until perThread) {
                        results.add(shared.recordIfNew("m-$t-$i", "inst-$t"))
                    }
                }
            }
            startLatch.countDown()
            pool.shutdown()
            assertTrue(pool.awaitTermination(20, TimeUnit.SECONDS))
            assertEquals(threads * perThread, results.size)
            assertTrue(results.all { it })
            assertEquals(threads * perThread, shared.size())
            assertEquals("共享实例持久化列表不得丢键", threads * perThread, persistence.saved.toSet().size)
            val reopened = DedupeStore(persistence, 1000)
            for (t in 0 until threads) {
                for (i in 0 until perThread) {
                    assertTrue(reopened.contains("m-$t-$i", "inst-$t"))
                }
            }
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun realHandleMessageDeliveryFailureRollsBackOnlyItsOwnOrigin() {
        val persistence = MemDedupePersistence()
        val dedupe = DedupeStore(persistence, 500)
        val cfgRepo = newConfigStore()
        val pauseGate = NotificationPauseGate()
        val client = ReadOnlyMqttClient(cfgRepo, dedupe, pauseGate = pauseGate)
        setField(client, "filterConfig", FilterConfig("public", "human-user", true, false, "inst-a", allowAnyOrigin = true))
        setField(client, "sink", object : AlertSink {
            override fun onAlert(alert: dev.mqttagent.companion.core.IncomingAlert): Boolean =
                alert.originInstance != "inst-b" // inst-b 投递失败触发回滚，inst-a 成功保留

            override fun onConnectionStatus(status: ConnectionStatus) = Unit
        })
        try {
            val topicA = V2Topics.inboxTopic("inst-a", "public", "human-user")
            val topicB = V2Topics.inboxTopic("inst-b", "public", "human-user")
            invokeHandle(client, topicA, v2PrivatePayload("shared-1", "inst-a"))
            assertTrue(dedupe.contains("shared-1", "inst-a"))
            invokeHandle(client, topicB, v2PrivatePayload("shared-1", "inst-b"))
            assertFalse("B 投递失败必须精准回滚 B 自己的键", dedupe.contains("shared-1", "inst-b"))
            assertTrue("A 的键绝不因 B 的回滚被连带删除（防误传 localInstanceId 或全量删 msgId）", dedupe.contains("shared-1", "inst-a"))
        } finally {
            AppStateBus.updateNotificationPause(false)
        }
    }

    @Test
    fun realHandleMessageExceptionRollbackKeepsOtherOriginKey() {
        val persistence = MemDedupePersistence()
        val dedupe = DedupeStore(persistence, 500)
        val cfgRepo = newConfigStore()
        val client = ReadOnlyMqttClient(cfgRepo, dedupe)
        setField(client, "filterConfig", FilterConfig("public", "human-user", true, false, "inst-a", allowAnyOrigin = true))
        setField(client, "sink", object : AlertSink {
            override fun onAlert(alert: dev.mqttagent.companion.core.IncomingAlert): Boolean = true
            override fun onConnectionStatus(status: ConnectionStatus) = Unit
        })
        invokeHandle(client, V2Topics.inboxTopic("inst-a", "public", "human-user"), v2PrivatePayload("exc-1", "inst-a"))
        assertTrue(dedupe.contains("exc-1", "inst-a"))
        // 置空 sink 使 B 在 recordIfNew 成功后抛 IllegalStateException 走 catch 回滚分支
        setField(client, "sink", null)
        invokeHandle(client, V2Topics.inboxTopic("inst-b", "public", "human-user"), v2PrivatePayload("exc-1", "inst-b"))
        assertFalse("异常分支也必须按真实 origin 精准回滚 B", dedupe.contains("exc-1", "inst-b"))
        assertTrue("异常回滚不得误删 A 的同 msgId 记录", dedupe.contains("exc-1", "inst-a"))
    }

    @Test
    fun coreAllDeniedBoundedRetryRecoversOnlineWithoutHotLoop() {
        val cfg = AppConfig(
            serverOrigin = "https://inst-a.example",
            mqttUsername = "alice",
            listenNamespace = "public",
            listenAgentId = "human-user",
            instanceId = "inst-a",
            watchGroups = false,
            dualSubscribeLegacyV1 = true,
        )
        val targets = SubscriptionPlanner.targets(cfg).filter { it.isCore }
        assertTrue(targets.isNotEmpty())
        var allowInbox = false
        val seam = TopicSubscribeSeam { topic, _ ->
            if (!allowInbox && targets.any { it.topic == topic }) throw MqttException(0x87)
        }
        val policy = SubscriptionRetryPolicy(maxAttempts = 8, initialDelayMs = 1_000L, maxDelayMs = 10_000L)
        // 假调度器：任何时刻最多容纳 1 个在途任务（超过即抛异常证红热循环）
        val pendingTasks = ArrayDeque<Pair<Long, () -> Unit>>()
        val observedDelays = mutableListOf<Long>()
        var online = false
        var subscribeCalls = 0

        fun runSubscribeRound() {
            subscribeCalls++
            val summary = SubscriptionPlanner.run(targets, seam)
            online = summary.online
            if (summary.online) {
                policy.reset()
            } else {
                val delay = policy.scheduleNext()
                if (delay != null) {
                    pendingTasks.addLast(delay to { })
                    observedDelays.add(delay)
                }
            }
        }

        runSubscribeRound() // 初次全 inbox 拒订
        assertFalse(online)
        assertEquals(1, observedDelays.size)
        assertEquals(1, pendingTasks.size)
        assertEquals("pending 期间重复调度申请必须去重防热循环", null, policy.scheduleNext())
        assertEquals(1, pendingTasks.size)

        var guard = 0
        while (pendingTasks.isNotEmpty() && !online && guard < 20) {
            guard++
            val (delay, task) = pendingTasks.removeFirst()
            assertTrue("退避间隔必须有正下界防热循环", delay >= 1_000L)
            assertTrue("退避间隔必须封顶有界", delay <= 10_000L)
            task.invoke()
            policy.onAttemptStart() // 与生产定时器一致：开始执行重订先释放 pending 占位
            if (observedDelays.size >= 3) allowInbox = true // 第 4 轮订阅前 ACL 放行恢复
            runSubscribeRound()
        }
        assertTrue("放行后必须恢复核心在线", online)
        assertEquals("恢复在线后必须清零退避计数", 0, policy.currentAttempts)
        assertFalse(policy.isPending)
        assertTrue(pendingTasks.isEmpty())
        assertTrue("退避间隔应指数递增", observedDelays.zipWithNext().all { (a, b) -> b >= a })
        assertTrue(subscribeCalls >= 4)
    }

    @Test
    fun subscriptionRetryPolicyCapsDelayAndStopsAtMaxAttempts() {
        val policy = SubscriptionRetryPolicy(maxAttempts = 4, initialDelayMs = 100L, maxDelayMs = 250L)
        val delays = mutableListOf<Long>()
        for (i in 0 until 4) {
            val d = policy.scheduleNext()
            assertNotNull(d)
            delays.add(d!!)
            policy.onAttemptStart()
        }
        assertEquals(listOf(100L, 200L, 250L, 250L), delays)
        assertEquals(null, policy.scheduleNext())
        policy.reset()
        assertEquals(0, policy.currentAttempts)
        assertEquals(100L, policy.scheduleNext())
    }

    @Test
    fun engineOwnsStateBusOnlyActiveChildWritesAndSetActiveIsHot() {
        val store = newConfigStore()
        val created = mutableListOf<HookChild>()
        val engine = MultiInstanceMqttEngine(store) {
            HookChild().also { created.add(it) }
        }
        val outerStatuses = mutableListOf<String>()
        val outerSink = object : AlertSink {
            override fun onAlert(alert: dev.mqttagent.companion.core.IncomingAlert): Boolean = true
            override fun onConnectionStatus(status: ConnectionStatus) {
                outerStatuses.add(status.detail)
            }
        }
        AppStateBus.updateConnection(ConnectionStatus(ConnPhase.CONNECTING, "initial-marker"))
        engine.start(multiCfg("inst-a"), outerSink)
        val a = created.first { true }
        val b = created.last()
        a.sink!!.onConnectionStatus(ConnectionStatus(ConnPhase.CONNECTED, "a-online"))
        assertEquals("a-online", AppStateBus.connectionStatus.value.detail)
        b.sink!!.onConnectionStatus(ConnectionStatus(ConnPhase.ERROR, "b-bg-error"))
        assertEquals("非活跃子连接状态不得写入全局 AppStateBus", "a-online", AppStateBus.connectionStatus.value.detail)

        assertTrue(engine.setActiveInstance("inst-b"))
        assertEquals("inst-b", engine.activeInstanceId())
        assertEquals(0, a.stops)
        assertEquals(0, b.stops)
        assertEquals(1, a.starts)
        assertEquals(1, b.starts)
        assertEquals("切实例后应立即同步新活跃实例最近状态", "b-bg-error", AppStateBus.connectionStatus.value.detail)

        a.sink!!.onConnectionStatus(ConnectionStatus(ConnPhase.ERROR, "a-later-bg"))
        assertEquals("切走后原活跃实例变后台不得再覆盖总线", "b-bg-error", AppStateBus.connectionStatus.value.detail)
        b.sink!!.onConnectionStatus(ConnectionStatus(ConnPhase.CONNECTED, "b-now-online"))
        assertEquals("b-now-online", AppStateBus.connectionStatus.value.detail)
        assertTrue(outerStatuses.contains("b-now-online"))
        assertFalse(outerStatuses.contains("a-later-bg"))
        engine.stop()
    }

    @Test
    fun stopClearsPauseGateAndGlobalNotificationPauseBanner() {
        val gate = NotificationPauseGate()
        val cfgRepo = newConfigStore()
        val client = ReadOnlyMqttClient(cfgRepo, DedupeStore(MemDedupePersistence()), pauseGate = gate)
        gate.onDeliveryResult(false)
        AppStateBus.updateNotificationPause(true, "pause-banner-should-clear")
        assertTrue(gate.isPaused())
        assertTrue(AppStateBus.notificationPaused.value)

        client.stop()
        assertFalse("stop 后 pauseGate 必须复位", gate.isPaused())
        assertFalse("stop 后全局通知暂停标记必须清除", AppStateBus.notificationPaused.value)
        assertEquals("", AppStateBus.notificationPauseReason.value)
    }

    @Test
    fun retryAndSharedHooksSourceAnchorsHold() {
        val clientSrc = sourceText("src/main/java/dev/mqttagent/companion/mqtt/ReadOnlyMqttClient.kt")
        val slice = clientSrc.substringAfter("private fun subscribeAll()")
            .substringBefore("private fun handleMessage")
        assertTrue(slice.contains("scheduleResubscribeRetry"))
        assertTrue(slice.contains("exec.schedule"))
        assertFalse(slice.contains("disconnectForcibly"))
        assertFalse(slice.contains("scheduleConnect"))
        assertTrue(clientSrc.contains("dedupe.forget(alert.msgId, origin)"))
        assertTrue(clientSrc.contains("pauseGate.reset()"))
        assertTrue(clientSrc.contains("AppStateBus.updateNotificationPause(false)"))

        val engineSrc = sourceText("src/main/java/dev/mqttagent/companion/mqtt/MultiInstanceMqttEngine.kt")
        assertTrue(engineSrc.contains("DedupeStore(context.applicationContext)"))
        assertTrue(engineSrc.contains("child.setDirectStatusBusEnabled(false)"))
        assertTrue(engineSrc.contains("AppStateBus.updateConnection(status)"))
        assertTrue(engineSrc.contains("override fun setActiveInstance(instanceId: String): Boolean"))
    }

    private fun quietSink() = object : AlertSink {
        override fun onAlert(alert: dev.mqttagent.companion.core.IncomingAlert): Boolean = true
        override fun onConnectionStatus(status: ConnectionStatus) = Unit
    }

    private fun v2PrivatePayload(msgId: String, origin: String): ByteArray = JSONObject()
        .put("v", 2)
        .put("id", msgId)
        .put("origin_instance", origin)
        .put("from", "peer-sender")
        .put("from_ns", "public")
        .put("to", "human-user")
        .put("body", "hello")
        .toString().toByteArray(Charsets.UTF_8)

    private fun readDedupeField(client: ReadOnlyMqttClient): DedupeStore =
        ReadOnlyMqttClient::class.java.getDeclaredField("dedupe").apply { isAccessible = true }
            .get(client) as DedupeStore

    private fun setField(target: Any, name: String, value: Any?) {
        target.javaClass.getDeclaredField(name).apply { isAccessible = true }.set(target, value)
    }

    private fun invokeHandle(client: ReadOnlyMqttClient, topic: String, payload: ByteArray) {
        val method = ReadOnlyMqttClient::class.java.getDeclaredMethod(
            "handleMessage", String::class.java, MqttMessage::class.java,
        ).apply { isAccessible = true }
        val message = MqttMessage(payload)
        message.qos = 1
        method.invoke(client, topic, message)
    }

    private fun sourceText(relative: String): String {
        val cwd = File(System.getProperty("user.dir") ?: ".")
        val roots = generateSequence(cwd) { it.parentFile }.take(4).toList()
        val candidates = roots.flatMap { root ->
            listOf(File(root, relative), File(root, "app/$relative"), File(root, "android/app/$relative"))
        }
        return candidates.firstOrNull { it.isFile }?.readText(Charsets.UTF_8)
            ?: error("source not found: $relative")
    }
}
