package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.AlertSink
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.ConnectionStatus
import dev.mqttagent.companion.core.IncomingAlert
import dev.mqttagent.companion.core.InstanceConfig
import dev.mqttagent.companion.core.MqttObserverEngine
import dev.mqttagent.companion.security.ConfigStore
import dev.mqttagent.companion.security.FakeSecretKeyProvider
import dev.mqttagent.companion.security.KeystoreCrypto
import dev.mqttagent.companion.security.MemoryFileStore
import dev.mqttagent.companion.security.MemoryKeyValueStore
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

class MultiInstanceEngineAndMergeTest {

    private class FakeChildEngine : MqttObserverEngine {
        var starts = 0
        var stops = 0
        var running = false
        val configs = mutableListOf<AppConfig>()
        var sink: AlertSink? = null
        var networkEvents = 0
        var alertsReturn = true

        override fun start(config: AppConfig, sink: AlertSink) {
            starts++
            this.sink = sink
            configs.add(config)
            running = true
        }

        override fun stop() {
            stops++
            running = false
        }

        override fun onNetworkAvailable() {
            networkEvents++
        }

        override fun onNetworkLost() {
            networkEvents++
        }

        override fun isRunning(): Boolean = running
    }

    private fun profile(id: String, origin: String = "https://$id.example", ns: String = "public") =
        InstanceConfig(
            instanceId = id,
            serverOrigin = origin,
            mqttUsername = "u-$id",
            listenNamespace = ns,
            listenAgentId = "human-user",
            allowedOrigins = listOf("peer-$id"),
        )

    private fun multiConfig(active: String, profiles: List<InstanceConfig>) = AppConfig(
        serverOrigin = profiles.first { it.instanceId == active }.serverOrigin,
        mqttUsername = "u-$active",
        instanceId = active,
        activeInstanceId = active,
        instances = profiles,
    )

    private fun newEngine(factoryLog: MutableList<FakeChildEngine>): MultiInstanceMqttEngine {
        val store = ConfigStore(
            MemoryKeyValueStore(), MemoryFileStore(),
            KeystoreCrypto(FakeSecretKeyProvider()),
        )
        return MultiInstanceMqttEngine(store) {
            FakeChildEngine().also { factoryLog.add(it) }
        }
    }

    private fun quietSink(statuses: MutableList<ConnectionStatus>? = null) = object : AlertSink {
        override fun onAlert(alert: IncomingAlert): Boolean = alert.msgId != "drop-me"
        override fun onConnectionStatus(status: ConnectionStatus) {
            statuses?.add(status)
        }
    }

    @Test
    fun multipleInstancesStartIndependentSessionsWithOwnOriginAndNs() {
        val created = mutableListOf<FakeChildEngine>()
        val engine = newEngine(created)
        val cfg = multiConfig(
            "inst-a",
            listOf(profile("inst-a", ns = "public"), profile("inst-b", origin = "https://[2001:db8::2]", ns = "org/proj")),
        )
        engine.start(cfg, quietSink())
        assertEquals(2, created.size)
        assertEquals(2, engine.childCount())
        assertTrue(engine.isRunning())
        assertEquals("https://inst-a.example", created[0].configs.single().serverOrigin)
        assertEquals("https://[2001:db8::2]", created[1].configs.single().serverOrigin)
        assertEquals("org/proj", created[1].configs.single().listenNamespace)
        assertEquals("", created[0].configs.single().clientId)
        assertEquals("public", created[0].configs.single().listenNamespace)
    }

    @Test
    fun switchingActiveInstanceKeepsAllBackgroundSubscriptionsAndSessionsAlive() {
        val created = mutableListOf<FakeChildEngine>()
        val store = ConfigStore(
            MemoryKeyValueStore(), MemoryFileStore(),
            KeystoreCrypto(FakeSecretKeyProvider()),
        )
        val engine = MultiInstanceMqttEngine(store) { FakeChildEngine().also { created.add(it) } }
        val profiles = listOf(profile("inst-a"), profile("inst-b"))
        profiles.forEach { store.saveInstanceConfig(it) }
        engine.start(store.loadConfig().copy(activeInstanceId = "inst-a", instanceId = "inst-a"), quietSink())
        assertEquals(2, created.size)

        val switched = store.setActiveInstanceId("inst-b") ?: error("switch failed")
        engine.start(switched, quietSink())
        assertEquals("inst-b", engine.activeInstanceId())
        assertEquals("切实例不得新建/替换子连接会话", 2, created.size)
        assertEquals(0, created[0].stops)
        assertEquals(0, created[1].stops)
        assertEquals(1, created[0].starts)
        assertEquals(1, created[1].starts)
        assertTrue(created.all { it.running })
    }

    @Test
    fun profileChangeRestartsOnlyChangedChildAndRemovalStopsOnlyRemoved() {
        val created = mutableListOf<FakeChildEngine>()
        val engine = newEngine(created)
        val a = profile("inst-a")
        val b = profile("inst-b")
        engine.start(multiConfig("inst-a", listOf(a, b)), quietSink())
        val firstA = created[0]
        val firstB = created[1]

        val bChanged = b.copy(serverOrigin = "https://b-new.example")
        engine.start(multiConfig("inst-a", listOf(a, bChanged)), quietSink())
        assertEquals(0, firstA.stops)
        assertEquals(1, firstA.starts)
        assertEquals(1, firstB.stops)
        assertEquals(3, created.size)
        assertEquals("https://b-new.example", created.last().configs.single().serverOrigin)

        engine.start(multiConfig("inst-a", listOf(a)), quietSink())
        assertEquals(0, firstA.stops)
        assertEquals(1, created.last().stops)
        assertEquals(1, engine.childCount())
    }

    @Test
    fun onlyActiveChildStatusSurfacedWhileAllChildAlertsDeliverWithOrigin() {
        val statuses = mutableListOf<ConnectionStatus>()
        val freshCreated = mutableListOf<FakeChildEngine>()
        val fresh = newEngine(freshCreated)
        fresh.start(multiConfig("inst-a", listOf(profile("inst-a"), profile("inst-b"))), quietSink(statuses))
        val a = freshCreated[0]
        val b = freshCreated[1]
        a.sink!!.onConnectionStatus(ConnectionStatus(dev.mqttagent.companion.core.ConnPhase.CONNECTED, "a-ok"))
        b.sink!!.onConnectionStatus(ConnectionStatus(dev.mqttagent.companion.core.ConnPhase.ERROR, "b-err"))
        assertEquals(1, statuses.size)
        assertEquals("a-ok", statuses.single().detail)

        assertTrue(b.sink!!.onAlert(alert("m1", origin = "")))
        assertFalse(b.sink!!.onAlert(alert("drop-me", origin = "inst-b")))

        // Switch active to inst-b without restarting children: now B status surfaces, A suppressed.
        fresh.start(multiConfig("inst-b", listOf(profile("inst-a"), profile("inst-b"))), quietSink(statuses))
        assertEquals(0, a.stops)
        a.sink!!.onConnectionStatus(ConnectionStatus(dev.mqttagent.companion.core.ConnPhase.ERROR, "a-later"))
        b.sink!!.onConnectionStatus(ConnectionStatus(dev.mqttagent.companion.core.ConnPhase.CONNECTED, "b-now-active"))
        assertEquals(listOf("a-ok", "b-now-active"), statuses.map { it.detail })
    }

    @Test
    fun alertsWithBlankOriginTaggedWithOwningInstanceId() {
        val created = mutableListOf<FakeChildEngine>()
        val engine = newEngine(created)
        val received = mutableListOf<String>()
        val sink = object : AlertSink {
            override fun onAlert(alert: IncomingAlert): Boolean {
                received.add(alert.originInstance)
                return true
            }
            override fun onConnectionStatus(status: ConnectionStatus) = Unit
        }
        engine.start(multiConfig("inst-a", listOf(profile("inst-a"), profile("inst-b"))), sink)
        created[1].sink!!.onAlert(alert("x1", origin = ""))
        assertEquals(listOf("inst-b"), received)
    }

    @Test
    fun networkCallbacksFanOutAndStopStopsEveryChild() {
        val created = mutableListOf<FakeChildEngine>()
        val engine = newEngine(created)
        engine.start(multiConfig("inst-a", listOf(profile("inst-a"), profile("inst-b"))), quietSink())
        engine.onNetworkAvailable()
        engine.onNetworkLost()
        assertTrue(created.all { it.networkEvents == 2 })
        engine.stop()
        assertTrue(created.all { !it.running && it.stops == 1 })
        assertFalse(engine.isRunning())
        assertEquals(0, engine.childCount())
    }

    @Test
    fun desiredProfilesDedupAndActiveFallbackPure() {
        val single = AppConfig(serverOrigin = "https://s.example", mqttUsername = "u")
        assertEquals(1, MultiInstanceMqttEngine.desiredProfiles(single).size)
        val dup = single.copy(instances = listOf(profile("inst-a"), profile("inst-a"), profile("inst-b")))
        assertEquals(listOf("inst-a", "inst-b"), MultiInstanceMqttEngine.desiredProfiles(dup).map { it.instanceId })
        val resolved = MultiInstanceMqttEngine.resolveActiveInstanceId(
            single.copy(activeInstanceId = "missing"), listOf(profile("inst-a"), profile("inst-b")),
        )
        assertEquals("inst-a", resolved)
    }

    @Test
    fun fragmentFilesDeletedAndMergedFilesUnderBudgetWithPreservedSymbols() {
        org.junit.Assert.assertNull(locate("src/main/java/dev/mqttagent/companion/mqtt/AckCircuitBreaker.kt"))
        org.junit.Assert.assertNull(locate("src/main/java/dev/mqttagent/companion/ui/MainOverlayController.kt"))

        val mainPath = "src/main/java/dev/mqttagent/companion/ui/MainActivity.kt"
        val mainText = locate(mainPath)!!.readText(Charsets.UTF_8)
        assertTrue(mainText.lines().size <= 800)
        listOf(
            "class MainOverlayController", "enum class Mode", "interface Actions",
            "HttpStatusAction.CERT -> overlays.cert", "HttpStatusAction.HTTP -> overlays.http",
            "loadClientCertMaterialFor", "profileFor(activeWebInstanceId)", "RoutePolicy.hashFor",
        ).forEach { assertTrue("MainActivity 缺锚：$it", mainText.contains(it)) }

        val clientPath = "src/main/java/dev/mqttagent/companion/mqtt/ReadOnlyMqttClient.kt"
        val clientText = locate(clientPath)!!.readText(Charsets.UTF_8)
        assertTrue(clientText.lines().size <= 800)
        assertTrue(clientText.contains("internal class AckCircuitBreaker"))
        assertTrue(clientText.contains("class PoisonDropCounter"))

        val cfgStoreText = locate("src/main/java/dev/mqttagent/companion/security/ConfigStore.kt")!!
            .readText(Charsets.UTF_8)
        assertTrue(cfgStoreText.lines().size <= 800)
    }

    @Test
    fun perInstanceAppConfigUrlsAndWssForIpv6() {
        val a = profile("inst-a", origin = "https://a.example")
        val b = profile("inst-b", origin = "https://[2001:db8::5]:8443").copy(webuiBasePath = "/custom")
        val cfg = multiConfig("inst-a", listOf(a, b))
        assertEquals("https://a.example", a.serverOrigin)
        assertEquals("https://[2001:db8::5]:8443", cfg.profileFor("inst-b").serverOrigin)
        assertEquals("https://[2001:db8::5]:8443/custom/", cfg.webuiRootUrlFor("inst-b"))
        assertEquals("wss://[2001:db8::5]:8443/mqtt", b.wssUrl())
        assertEquals("https://a.example/mqtt-agent/", cfg.webuiRootUrlFor("inst-a"))
        assertNotEquals(cfg.webuiRootUrlFor("inst-a"), cfg.webuiRootUrlFor("inst-b"))
    }

    private fun alert(id: String, origin: String) = IncomingAlert(
        msgId = id, namespace = "public", sender = "peer", bodyPreview = "body", originInstance = origin,
    )

    private fun locate(relative: String): File? {
        val cwd = File(System.getProperty("user.dir") ?: ".")
        val roots = generateSequence(cwd) { it.parentFile }.take(4).toList()
        val candidates = roots.flatMap { root ->
            listOf(File(root, relative), File(root, "app/$relative"), File(root, "android/app/$relative"))
        }
        return candidates.firstOrNull { it.isFile }
    }
}
