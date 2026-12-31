package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.security.ConfigStore
import dev.mqttagent.companion.security.FakeSecretKeyProvider
import dev.mqttagent.companion.security.KeystoreCrypto
import dev.mqttagent.companion.security.MemoryFileStore
import dev.mqttagent.companion.security.MemoryKeyValueStore
import org.json.JSONArray
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/** 批 65 T3：allowedOrigins 空白名单默认 v2/+ 单层通配、非空白名单精确订阅与入站安全校验。 */
class V2WildcardOriginTest {
    private val cloudOrigin = "inst-a1b2c3d4e5f6"

    private fun json(vararg pairs: Pair<String, Any?>): ByteArray =
        JSONObject().apply { pairs.forEach { (k, v) -> put(k, v) } }.toString().toByteArray(Charsets.UTF_8)

    private fun baseConfig(
        allowedOrigins: List<String> = emptyList(),
        dualSubscribeLegacyV1: Boolean = false,
    ): AppConfig = AppConfig(
        instanceId = "inst-a",
        allowedOrigins = allowedOrigins,
        listenNamespace = "org/proj",
        listenAgentId = "human-user",
        watchGroups = true,
        dualSubscribeLegacyV1 = dualSubscribeLegacyV1,
    )

    private fun newConfigStore(): ConfigStore = ConfigStore(
        MemoryKeyValueStore(), MemoryFileStore(), KeystoreCrypto(FakeSecretKeyProvider()),
    )

    @Test
    fun blankAllowedOriginsPlansSingleLevelWildcardWithoutV2Hash() {
        val targets = SubscriptionPlanner.targets(baseConfig())
        val topics = targets.map { it.topic }
        assertEquals(2, topics.size)
        assertTrue(topics.contains("v2/+/org%2Fproj/tasks/human-user/inbox"))
        assertTrue(topics.contains("v2/+/org%2Fproj/groups/+/messages"))
        assertTrue(targets.all { it.topic.startsWith("v2/+/") })
        assertTrue(targets.none { it.topic.contains("#") })
        assertTrue(targets.none { it.topic.contains("v2/local") })
        val core = targets.single { it.isCore }
        assertEquals("v2/+/org%2Fproj/tasks/human-user/inbox", core.topic)
        assertEquals("+", core.originInstance)
        assertTrue(targets.single { !it.isCore }.topic.endsWith("/groups/+/messages"))

        val dualTopics = SubscriptionPlanner.targets(baseConfig(dualSubscribeLegacyV1 = true)).map { it.topic }
        assertTrue(dualTopics.contains("v2/+/org%2Fproj/tasks/human-user/inbox"))
        assertTrue(dualTopics.contains("v2/+/org%2Fproj/groups/+/messages"))
        assertTrue(dualTopics.contains("org/proj/tasks/human-user/inbox"))
        assertTrue(dualTopics.contains("org/proj/groups/+/messages"))
        assertTrue(dualTopics.none { it.contains("#") })

        val noGroups = SubscriptionPlanner.targets(baseConfig().copy(watchGroups = false))
        assertEquals(listOf("v2/+/org%2Fproj/tasks/human-user/inbox"), noGroups.map { it.topic })
        assertTrue(
            SubscriptionPlanner.targets(baseConfig().copy(allowedOrigins = listOf("  ")))
                .all { it.topic.startsWith("v2/+/") },
        )
    }

    @Test
    fun wildcardOriginFilterBuildersAreSeparateFromInboundParser() {
        assertEquals(
            "v2/+/org%2Fproj/tasks/human-user/inbox",
            V2Topics.wildcardOriginInboxFilter("org/proj", "human-user"),
        )
        assertEquals("v2/+/org%2Fproj/groups/+/messages", V2Topics.wildcardOriginGroupFilter("org/proj"))
        assertEquals("+", V2Topics.WILDCARD_ORIGIN)
        assertTrue(runCatching { V2Topics.wildcardOriginInboxFilter("org/proj", "Bad Seat") }.isFailure)
        assertTrue(runCatching { V2Topics.wildcardOriginInboxFilter("org/+", "human-user") }.isFailure)
        assertTrue(runCatching { V2Topics.wildcardOriginGroupFilter("org/#") }.isFailure)

        val rejected = listOf(
            "v2/+/org%2Fproj/tasks/human-user/inbox",
            "v2/inst-a/org%2Fproj/tasks/+/inbox",
            "v2/inst-a/org%2Fproj/groups/+/messages",
            "v2/inst-a/org%2Fproj/groups/#/messages",
            "v2/#/org%2Fproj/tasks/human-user/inbox",
            "v2/inst-#/org%2Fproj/tasks/human-user/inbox",
            "v2/inst-a/+/tasks/human-user/inbox",
            "v2//org%2Fproj/tasks/human-user/inbox",
        )
        rejected.forEach { assertNull("入站业务主题严禁通配符或空 origin：$it", V2Topics.parseBusinessTopic(it)) }
        assertNotNull(
            V2Topics.parseBusinessTopic("v2/$cloudOrigin/org%2Fproj/tasks/human-user/inbox"),
        )
    }

    @Test
    fun wildcardFilterAcceptsRealCloudOriginInboxAndGroup() {
        val cfg = FilterConfig(
            listenNamespace = "org/proj",
            listenAgentId = "human-user",
            watchGroups = true,
            watchMentionAll = true,
            localInstanceId = "local",
            allowAnyOrigin = true,
        )
        val inboxTopic = "v2/$cloudOrigin/org%2Fproj/tasks/human-user/inbox"
        val inboxPayload = json(
            "id" to "w1", "v" to 2, "origin_instance" to cloudOrigin,
            "from" to "peer-seat", "from_ns" to "org/proj", "to" to "human-user", "body" to "cloud push",
        )
        val inboxResult = EnvelopeFilter.classify(inboxTopic, inboxPayload, cfg)
        assertEquals(EnvelopeState.Accepted, inboxResult.state)
        assertEquals(cloudOrigin, inboxResult.originInstance)
        assertEquals(cloudOrigin, inboxResult.alert?.originInstance)
        assertNotNull(EnvelopeFilter.filter(inboxTopic, inboxPayload, cfg))

        val withoutOriginField = json(
            "id" to "w2", "v" to 2, "from" to "peer", "from_ns" to "org/proj", "body" to "no origin field",
        )
        val noOriginResult = EnvelopeFilter.classify(inboxTopic, withoutOriginField, cfg)
        assertEquals(EnvelopeState.Accepted, noOriginResult.state)
        assertEquals(cloudOrigin, noOriginResult.alert?.originInstance)

        val groupTopic = "v2/$cloudOrigin/org%2Fproj/groups/ops/messages"
        val groupPayload = json(
            "id" to "wg1", "v" to 2, "origin_instance" to cloudOrigin,
            "from" to "peer", "from_ns" to "org/proj", "body" to "hi",
            "mentions" to JSONArray(listOf("local:org/proj/human-user")),
        )
        val groupResult = EnvelopeFilter.classify(groupTopic, groupPayload, cfg)
        assertEquals(EnvelopeState.Accepted, groupResult.state)
        assertEquals(cloudOrigin, groupResult.alert?.originInstance)
        assertTrue(groupResult.alert!!.isGroup)
        assertEquals("ops", groupResult.alert?.room)

        val remoteMentionAll = json(
            "id" to "wg2", "v" to 2, "origin_instance" to cloudOrigin,
            "from" to "peer", "from_ns" to "org/proj", "body" to "all",
            "mention_all" to true,
        )
        assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(groupTopic, remoteMentionAll, cfg).state)
    }

    @Test
    fun wildcardFilterRejectsOriginMismatchWildcardSegmentsAndIllegalForms() {
        val cfg = FilterConfig(
            listenNamespace = "org/proj",
            listenAgentId = "human-user",
            watchGroups = true,
            watchMentionAll = true,
            localInstanceId = "local",
            allowAnyOrigin = true,
        )
        val topic = "v2/$cloudOrigin/org%2Fproj/tasks/human-user/inbox"

        val mismatch = json(
            "id" to "x1", "v" to 2, "origin_instance" to "inst-other",
            "from" to "peer", "from_ns" to "org/proj", "body" to "x",
        )
        val mismatchResult = EnvelopeFilter.classify(topic, mismatch, cfg)
        assertEquals(EnvelopeState.DropPoison, mismatchResult.state)
        assertEquals("origin-instance-mismatch", mismatchResult.reason)

        val nonString = json("id" to "x2", "v" to 2, "origin_instance" to 42, "from" to "peer", "body" to "x")
        assertEquals(EnvelopeState.DropPoison, EnvelopeFilter.classify(topic, nonString, cfg).state)

        for (badOrigin in listOf("+", "#")) {
            val payload = json(
                "id" to "x3", "v" to 2, "origin_instance" to badOrigin, "from" to "peer", "body" to "x",
            )
            assertEquals(
                "信封通配 origin 必须拒：$badOrigin",
                EnvelopeState.DropPoison,
                EnvelopeFilter.classify(topic, payload, cfg).state,
            )
        }

        val badTopics = listOf(
            "v2/+/org%2Fproj/tasks/human-user/inbox",
            "v2/#/org%2Fproj/tasks/human-user/inbox",
            "v2//org%2Fproj/tasks/human-user/inbox",
            "v2/$cloudOrigin+/org%2Fproj/tasks/human-user/inbox",
            "v2/inst#/org%2Fproj/tasks/human-user/inbox",
            "v2/$cloudOrigin/org%2Fproj/groups/+/messages",
            "v2/$cloudOrigin/org%2Fproj/groups/#/messages",
        )
        val validPayload = json(
            "id" to "x4", "v" to 2, "origin_instance" to cloudOrigin,
            "from" to "peer", "from_ns" to "org/proj", "body" to "x",
        )
        badTopics.forEach { badTopic ->
            val result = EnvelopeFilter.classify(badTopic, validPayload, cfg)
            assertNotEquals("非法/通配主题不得 Accepted：$badTopic", EnvelopeState.Accepted, result.state)
            assertNull(EnvelopeFilter.filter(badTopic, validPayload, cfg))
        }
    }

    @Test
    fun nonEmptyAllowedOriginsKeepsExactWhitelistSubscriptionsAndFilter() {
        val cfg = baseConfig(allowedOrigins = listOf("inst-b"))
        val targets = SubscriptionPlanner.targets(cfg)
        val topics = targets.map { it.topic }
        assertEquals(
            listOf(
                "v2/inst-a/org%2Fproj/tasks/human-user/inbox",
                "v2/inst-a/org%2Fproj/groups/+/messages",
                "v2/inst-b/org%2Fproj/tasks/human-user/inbox",
                "v2/inst-b/org%2Fproj/groups/+/messages",
            ),
            topics,
        )
        assertTrue(topics.none { it.contains("v2/+") || it.contains("v2/#") || it.contains("inst-c") })
        val dualTopics = SubscriptionPlanner.targets(cfg.copy(dualSubscribeLegacyV1 = true)).map { it.topic }
        assertEquals(6, dualTopics.size)
        assertTrue(dualTopics.none { it.contains("v2/+") || it.contains("v2/#") })

        val filterCfg = FilterConfig(
            listenNamespace = "org/proj",
            listenAgentId = "human-user",
            watchGroups = true,
            watchMentionAll = true,
            localInstanceId = "inst-a",
            allowedOrigins = listOf("inst-b"),
            allowAnyOrigin = false,
        )
        fun payload(origin: String, id: String) = json(
            "id" to id, "v" to 2, "origin_instance" to origin,
            "from" to "peer", "from_ns" to "org/proj", "body" to "hi",
        )
        for (origin in listOf("inst-a", "inst-b")) {
            val t = V2Topics.inboxTopic(origin, "org/proj", "human-user")
            val result = EnvelopeFilter.classify(t, payload(origin, "ok-$origin"), filterCfg)
            assertEquals(EnvelopeState.Accepted, result.state)
            assertEquals(origin, result.alert?.originInstance)
        }
        val outsiderTopic = V2Topics.inboxTopic("inst-c", "org/proj", "human-user")
        val outsider = EnvelopeFilter.classify(outsiderTopic, payload("inst-c", "bad-1"), filterCfg)
        assertEquals(EnvelopeState.Ignore, outsider.state)
        assertNull(EnvelopeFilter.filter(outsiderTopic, payload("inst-c", "bad-2"), filterCfg))
        val wildcardTopic = "v2/+/org%2Fproj/tasks/human-user/inbox"
        assertEquals(
            EnvelopeState.Ignore,
            EnvelopeFilter.classify(wildcardTopic, payload("inst-b", "bad-3"), filterCfg).state,
        )
    }

    @Test
    fun connectionTesterProbeTopicsMatchSubscriptionPlanner() {
        val tester = ConnectionTester(newConfigStore())
        val wildcardProbe = tester.probeTopics(baseConfig())
        assertEquals(listOf("v2/+/org%2Fproj/tasks/human-user/inbox"), wildcardProbe)

        val wildcardDualProbe = tester.probeTopics(baseConfig(dualSubscribeLegacyV1 = true))
        assertEquals("v2/+/org%2Fproj/tasks/human-user/inbox", wildcardDualProbe.first())
        assertEquals("org/proj/tasks/human-user/inbox", wildcardDualProbe.last())

        val exactCfg = baseConfig(allowedOrigins = listOf("inst-b"))
        val exactProbe = tester.probeTopics(exactCfg)
        assertEquals(
            listOf(
                "v2/inst-a/org%2Fproj/tasks/human-user/inbox",
                "v2/inst-b/org%2Fproj/tasks/human-user/inbox",
            ),
            exactProbe,
        )
        val exactDualProbe = tester.probeTopics(exactCfg.copy(dualSubscribeLegacyV1 = true))
        assertEquals(exactProbe, exactDualProbe.dropLast(1))
        assertEquals("org/proj/tasks/human-user/inbox", exactDualProbe.last())
        assertTrue((wildcardProbe + wildcardDualProbe + exactProbe + exactDualProbe).none { it.contains("#") })
    }

    @Test
    fun readOnlyClientPassesAllowedOriginsIntoFilterConfigAnchor() {
        val src = source("src/main/java/dev/mqttagent/companion/mqtt/ReadOnlyMqttClient.kt")
        val start = src.indexOf("filterConfig = FilterConfig(")
        assertTrue("ReadOnlyMqttClient 缺少 FilterConfig 构造", start >= 0)
        val slice = src.substring(start).substringBefore("this.sink = sink")
        assertTrue(
            "FilterConfig 构造必须透传 normalized.allowedOrigins（防回退为空白名单通配）",
            slice.contains("allowedOrigins = normalized.allowedOrigins,"),
        )
        assertTrue(
            "FilterConfig 构造必须显式按 allowedOrigins 是否为空设置 allowAnyOrigin",
            slice.contains("allowAnyOrigin = normalized.allowedOrigins.isEmpty(),"),
        )
        assertTrue(
            "FilterConfig 仍须保留 localInstanceId 透传",
            slice.contains("localInstanceId = normalized.instanceId.ifBlank { \"local\" },"),
        )
    }

    @Test
    fun defaultFilterConfigFailsClosedForEmptyAllowedOrigins() {
        val cfg = FilterConfig(
            listenNamespace = "org/proj",
            listenAgentId = "human-user",
            watchGroups = true,
            watchMentionAll = false,
            localInstanceId = "inst-a",
        )
        val remote = "inst-cloud-x"
        val remoteTopic = V2Topics.inboxTopic(remote, "org/proj", "human-user")
        val remotePayload = json(
            "id" to "fc-1", "v" to 2, "origin_instance" to remote,
            "from" to "cloud-peer", "from_ns" to "org/proj", "body" to "hi",
        )
        assertEquals(
            "未显式开启 allowAnyOrigin 时远端 origin 必须 fail-closed",
            EnvelopeState.Ignore,
            EnvelopeFilter.classify(remoteTopic, remotePayload, cfg).state,
        )
        assertNull(EnvelopeFilter.filter(remoteTopic, remotePayload, cfg))
        assertEquals(
            EnvelopeState.Ignore,
            EnvelopeFilter.classify(remoteTopic, remotePayload, cfg.copy(allowedOrigins = listOf("inst-b"))).state,
        )

        val localTopic = V2Topics.inboxTopic("inst-a", "org/proj", "human-user")
        val localPayload = json(
            "id" to "fc-2", "v" to 2, "origin_instance" to "inst-a",
            "from" to "peer", "from_ns" to "org/proj", "body" to "hi",
        )
        val localResult = EnvelopeFilter.classify(localTopic, localPayload, cfg)
        assertEquals(EnvelopeState.Accepted, localResult.state)
        assertEquals("inst-a", localResult.alert?.originInstance)

        assertEquals(
            "仅显式 allowAnyOrigin=true 才放行任意合法 origin",
            EnvelopeState.Accepted,
            EnvelopeFilter.classify(remoteTopic, remotePayload, cfg.copy(allowAnyOrigin = true)).state,
        )
    }

    @Test
    fun nonEmptyAllowedOriginsPassThroughFilterConfigEnforcesWhitelist() {
        val cfg = baseConfig(allowedOrigins = listOf("inst-b")).copy(
            listenNamespace = "org/proj",
            listenAgentId = "human-user",
            watchGroups = true,
            watchMentionAll = true,
        )
        // 与 ReadOnlyMqttClient.start() 相同的生产透传构造（源锚保证两处参数一致）。
        val filterCfg = FilterConfig(
            cfg.listenNamespace,
            cfg.listenAgentId,
            cfg.watchGroups,
            cfg.watchMentionAll,
            localInstanceId = cfg.instanceId.ifBlank { "local" },
            allowedOrigins = cfg.allowedOrigins,
            allowAnyOrigin = cfg.allowedOrigins.isEmpty(),
        )
        fun payload(origin: String, id: String) = json(
            "id" to id, "v" to 2, "origin_instance" to origin,
            "from" to "peer", "from_ns" to "org/proj", "body" to "hi",
        )
        for (allowed in listOf("inst-a", "inst-b")) {
            val topic = V2Topics.inboxTopic(allowed, "org/proj", "human-user")
            val result = EnvelopeFilter.classify(topic, payload(allowed, "ok-$allowed"), filterCfg)
            assertEquals(EnvelopeState.Accepted, result.state)
            assertEquals(allowed, result.alert?.originInstance)
        }
        val outsiderTopic = V2Topics.inboxTopic("inst-c", "org/proj", "human-user")
        assertEquals(
            EnvelopeState.Ignore,
            EnvelopeFilter.classify(outsiderTopic, payload("inst-c", "deny-1"), filterCfg).state,
        )
        assertNull(EnvelopeFilter.filter(outsiderTopic, payload("inst-c", "deny-2"), filterCfg))
    }

    private fun source(relative: String): String {
        val cwd = File(System.getProperty("user.dir") ?: ".")
        val roots = generateSequence(cwd) { it.parentFile }.take(4).toList()
        val candidates = roots.flatMap { root ->
            listOf(File(root, relative), File(root, "app/$relative"), File(root, "android/app/$relative"))
        }
        return candidates.firstOrNull { it.isFile }?.readText(Charsets.UTF_8)
            ?: error("source not found: $relative (cwd=$cwd)")
    }
}
