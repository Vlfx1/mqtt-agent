package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.AppConfig
import org.eclipse.paho.mqttv5.common.MqttException
import org.json.JSONArray
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

class V2TopicsAndEnvelopeTest {
    private val v2Cfg = FilterConfig(
        listenNamespace = "org/proj",
        listenAgentId = "human-user",
        watchGroups = true,
        watchMentionAll = true,
        localInstanceId = "inst-a",
        allowAnyOrigin = true,
    )

    private fun json(vararg pairs: Pair<String, Any?>): ByteArray =
        JSONObject().apply { pairs.forEach { (k, v) -> put(k, v) } }.toString().toByteArray()

    private fun v2GroupTopic(origin: String = "inst-b", ns: String = "org/proj", room: String = "default") =
        "v2/$origin/${V2Topics.encodeNs(ns)}/groups/$room/messages"

    @Test
    fun encodeDecodeNsCanonicalRoundTrip() {
        val cases = mapOf("public" to "public", "org/proj" to "org%2Fproj", "a/b/c" to "a%2Fb%2Fc", "a.b_c-d" to "a.b_c-d")
        for ((ns, enc) in cases) {
            assertEquals(enc, V2Topics.encodeNs(ns))
            assertFalse(enc.contains('/'))
            assertEquals(ns, V2Topics.decodeNs(enc))
            assertTrue(V2Topics.isValidNamespace(ns))
        }
    }

    @Test
    fun decodeNsRejectsNonCanonicalAndIllegalForms() {
        val bad = listOf(
            "", "a%2fb", "a/b", "a+b", "a#b", "\$SYS", "%72", "abc%ZZ", "abc%",
            "%2F", "a%2F", "a%2F%2Fb", "a%2F..%2Fb", "123", "123/abc", "Org", "公共",
            "a%2Fb%2Fc%2Fd%2Fe%2Ff%2Fg%2Fh%2Fi", "a".repeat(130), "a b", "a\\b",
        )
        bad.forEach { enc ->
            assertNull("必须拒绝非规范编码：$enc", V2Topics.decodeNs(enc))
        }
        listOf("public", "org/proj", "a.b-c_d").forEach { ns ->
            assertEquals(ns, V2Topics.decodeNs(V2Topics.encodeNs(ns)))
        }
    }

    @Test
    fun instanceIdValidationMatchesContract() {
        listOf("inst-a", "inst-b2", "local", "a1").forEach { assertTrue(it, V2Topics.isValidInstanceId(it)) }
        listOf("a", "Inst-a", "inst_a", "-bad", "", "a".repeat(64), "inst a").forEach {
            assertFalse(it, V2Topics.isValidInstanceId(it))
        }
    }

    @Test
    fun parseBusinessTopicExactSixSegments() {
        val inbox = V2Topics.parseBusinessTopic("v2/inst-b/org%2Fproj/tasks/human-user/inbox")
        assertNotNull(inbox)
        assertEquals("inst-b", inbox!!.originInstance)
        assertEquals("org/proj", inbox.namespace)
        assertFalse(inbox.isGroup)
        assertEquals("human-user", inbox.seat)

        val group = V2Topics.parseBusinessTopic(v2GroupTopic("inst-b", "org/proj", "ops"))
        assertNotNull(group)
        assertTrue(group!!.isGroup)
        assertEquals("ops", group.room)
        assertEquals("org/proj", group.namespace)

        listOf(
            "v2/inst-b/org%2Fproj/tasks/human-user",
            "v2/inst-b/org%2Fproj/tasks/human-user/inbox/extra",
            "v2/inst-b/org%2Fproj/agents/human-user/card",
            "v2/inst-b/org%2Fproj/agents/human-user/status",
            "v2/inst-b/org%2Fproj/tasks/human-user/results",
            "v2/Inst_B/org%2Fproj/tasks/human-user/inbox",
            "v2/inst-b/org%2fproj/tasks/human-user/inbox",
            "v2/inst-b/org%2Fproj/groups/BadRoom/messages",
        ).forEach { assertNull("非精确六段业务主题须拒：$it", V2Topics.parseBusinessTopic(it)) }
    }

    @Test
    fun v2PrivateEnvelopeV2AcceptedWithAlertAndOrigin() {
        val topic = V2Topics.inboxTopic("inst-b", "org/proj", "human-user")
        val payload = json(
            "id" to "m1", "v" to 2, "origin_instance" to "inst-b",
            "from" to "peer-seat", "from_ns" to "org/proj", "to" to "human-user", "body" to "hello v2",
        )
        val result = EnvelopeFilter.classify(topic, payload, v2Cfg)
        assertEquals(result.reason, EnvelopeState.Accepted, result.state)
        val alert = result.alert
        assertNotNull(alert)
        assertEquals("m1", alert!!.msgId)
        assertEquals("org/proj", alert.namespace)
        assertEquals("inst-b", alert.originInstance)
        assertEquals("hello v2", alert.bodyPreview)
        assertFalse(alert.isGroup)
        assertEquals(alert, EnvelopeFilter.filter(topic, payload, v2Cfg))
    }

    @Test
    fun v2EnvelopeWithoutOriginFieldUsesTopicSegmentOrigin() {
        val topic = V2Topics.inboxTopic("inst-b", "org/proj", "human-user")
        val payload = json("id" to "m2", "v" to 2, "from" to "peer", "body" to "no origin field")
        val r = EnvelopeFilter.classify(topic, payload, v2Cfg)
        assertEquals(EnvelopeState.Accepted, r.state)
        assertEquals("inst-b", r.alert?.originInstance)
    }

    @Test
    fun v2OriginMismatchAndNonStringOriginRejectedAsPoison() {
        val topic = V2Topics.inboxTopic("inst-b", "org/proj", "human-user")
        val mismatch = json("id" to "m3", "v" to 2, "origin_instance" to "inst-c", "from" to "peer", "body" to "x")
        val r1 = EnvelopeFilter.classify(topic, mismatch, v2Cfg)
        assertEquals(EnvelopeState.DropPoison, r1.state)
        assertEquals("origin-instance-mismatch", r1.reason)
        assertNull(EnvelopeFilter.filter(topic, mismatch, v2Cfg))

        val nonString = json("id" to "m4", "v" to 2, "origin_instance" to 123, "from" to "peer", "body" to "x")
        assertEquals(EnvelopeState.DropPoison, EnvelopeFilter.classify(topic, nonString, v2Cfg).state)
    }

    @Test
    fun v2WrongSeatInboxAndNonMessageTopicIgnored() {
        val wrongSeat = V2Topics.inboxTopic("inst-a", "org/proj", "other-seat")
        val payload = json("id" to "m5", "v" to 2, "from" to "peer", "body" to "x")
        assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(wrongSeat, payload, v2Cfg).state)
        val statusTopic = "v2/inst-a/org%2Fproj/agents/human-user/status"
        assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(statusTopic, payload, v2Cfg).state)
    }

    @Test
    fun ackKindOrAckForIgnoredWhileAckPrefixBodyDelivered() {
        val v2Inbox = V2Topics.inboxTopic("inst-a", "org/proj", "human-user")
        val v1Inbox = "org/proj/tasks/human-user/inbox"
        for (topic in listOf(v2Inbox, v1Inbox)) {
            val base = mutableListOf("id" to "k1", "from" to "peer", "from_ns" to "other", "body" to "hi")
            val kindAck = JSONObject(String(json(*base.toTypedArray()))).put("kind", "ack").toString().toByteArray()
            assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(topic, kindAck, v2Cfg).state)

            val ackForStr = json("id" to "k2", "from" to "peer", "from_ns" to "other", "body" to "hi", "ack_for" to "m1")
            assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(topic, ackForStr, v2Cfg).state)
            val ackForArr = json(
                "id" to "k3", "from" to "peer", "from_ns" to "other", "body" to "hi", "ack_for" to JSONArray(listOf("m1")),
            )
            assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(topic, ackForArr, v2Cfg).state)

            for (body in listOf("ack: hello", "ack: done", "ack:普通正文")) {
                val normal = json("id" to "k4", "from" to "peer", "from_ns" to "other", "body" to body)
                val r = EnvelopeFilter.classify(topic, normal, v2Cfg)
                assertEquals("普通 ack: 正文不得被吞（$topic）", EnvelopeState.Accepted, r.state)
                assertEquals(body, r.alert?.bodyPreview)
            }
            val emptyAckFor = json("id" to "k5", "from" to "peer", "from_ns" to "other", "body" to "hi", "ack_for" to "")
            assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(topic, emptyAckFor, v2Cfg).state)
        }
    }

    @Test
    fun v2GroupRequiresFullQualifiedMentionAndExactIndex() {
        val topic = v2GroupTopic("inst-b", "org/proj", "default")
        val fullMention = json(
            "id" to "g1", "v" to 2, "origin_instance" to "inst-b", "from" to "peer", "body" to "hi",
            "mentions" to JSONArray(listOf("inst-a:org/proj/human-user")), "mention_all" to false,
        )
        val r = EnvelopeFilter.classify(topic, fullMention, v2Cfg)
        assertEquals(EnvelopeState.Accepted, r.state)
        assertEquals(true, r.alert?.isGroup)
        assertEquals("default", r.alert?.room)
        assertEquals("org/proj", r.alert?.namespace)

        listOf(
            JSONArray(listOf("human-user")),
            JSONArray(listOf("inst-c:org/proj/human-user")),
            JSONArray(listOf("inst-a:org/proj/other-seat")),
        ).forEach { m ->
            val body = json("id" to "g2", "v" to 2, "from" to "peer", "body" to "hi", "mentions" to m)
            assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(topic, body, v2Cfg).state)
        }

        val trickyNs = "a/groups/b"
        val trickyTopic = v2GroupTopic("inst-b", trickyNs, "default")
        val trickyMention = json(
            "id" to "g3", "v" to 2, "from" to "peer", "body" to "hi",
            "mentions" to JSONArray(listOf("inst-a:$trickyNs/human-user")),
        )
        val rt = EnvelopeFilter.classify(trickyTopic, trickyMention, v2Cfg)
        assertEquals(EnvelopeState.Accepted, rt.state)
        assertEquals(trickyNs, rt.alert?.namespace)
        assertEquals("default", rt.alert?.room)
    }

    @Test
    fun legacyGroupMentionKeepsBareSeat() {
        val topic = "org/proj/groups/default/messages"
        val bare = json("id" to "g4", "from" to "peer", "body" to "hi", "mentions" to JSONArray(listOf("human-user")))
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(topic, bare, v2Cfg).state)
        val full = json("id" to "g5", "from" to "peer", "body" to "hi", "mentions" to JSONArray(listOf("inst-a:org/proj/human-user")))
        assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(topic, full, v2Cfg).state)
    }

    @Test
    fun v2SelfEchoRequiresMatchingOriginInstance() {
        val localTopic = V2Topics.inboxTopic("inst-a", "org/proj", "human-user")
        val localSelf = json("id" to "s1", "v" to 2, "origin_instance" to "inst-a", "from" to "human-user", "from_ns" to "org/proj", "body" to "me")
        assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(localTopic, localSelf, v2Cfg).state)

        val remoteTopic = V2Topics.inboxTopic("inst-b", "org/proj", "human-user")
        val remoteSameName = json("id" to "s2", "v" to 2, "origin_instance" to "inst-b", "from" to "human-user", "from_ns" to "org/proj", "body" to "peer with same seat id")
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(remoteTopic, remoteSameName, v2Cfg).state)
    }

    @Test
    fun futureV3AndSchemaAndFloatVersionStillDeferUnknown() {
        val v2Inbox = V2Topics.inboxTopic("inst-a", "org/proj", "human-user")
        val v3 = json("id" to "u1", "v" to 3, "wake" to false, "from" to "peer", "body" to "future")
        assertEquals(EnvelopeState.DeferUnknown, EnvelopeFilter.classify(v2Inbox, v3, v2Cfg).state)
        assertEquals(EnvelopeState.DeferUnknown, EnvelopeFilter.classify("other/topic", v3, v2Cfg).state)
        assertEquals(EnvelopeState.DeferUnknown, EnvelopeFilter.classify(v2Inbox, json("id" to "u2", "v" to 1.5), v2Cfg).state)
        assertEquals(EnvelopeState.DeferUnknown, EnvelopeFilter.classify(v2Inbox, json("id" to "u3", "schema" to "next"), v2Cfg).state)
    }

    @Test
    fun payloadPoisonStillDropPoisonOnV2Topic() {
        val v2Inbox = V2Topics.inboxTopic("inst-a", "org/proj", "human-user")
        assertEquals(EnvelopeState.DropPoison, EnvelopeFilter.classify(v2Inbox, ByteArray(0), v2Cfg).state)
        assertEquals(EnvelopeState.DropPoison, EnvelopeFilter.classify(v2Inbox, "not-json".toByteArray(), v2Cfg).state)
        assertEquals(EnvelopeState.DropPoison, EnvelopeFilter.classify(v2Inbox, json("from" to "peer"), v2Cfg).state)
    }

    @Test
    fun mentionAllHonorsSwitchOnV2() {
        val topic = v2GroupTopic("inst-a", "org/proj", "default")
        val all = json("id" to "ma1", "v" to 2, "from" to "peer", "body" to "all", "mention_all" to true)
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(topic, all, v2Cfg).state)
        assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(topic, all, v2Cfg.copy(watchMentionAll = false)).state)
        assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(topic, all, v2Cfg.copy(watchGroups = false)).state)
    }

    @Test
    fun defaultDualSubscribeTargetsCoverV1AndEachAllowedOriginV2() {
        val cfg = AppConfig(
            instanceId = "inst-a",
            allowedOrigins = listOf("inst-b", "inst-b", "bad_origin", "inst-a"),
            listenNamespace = "org/proj",
            listenAgentId = "human-user",
            watchGroups = true,
            dualSubscribeLegacyV1 = true,
        )
        assertTrue(cfg.dualSubscribeLegacyV1)
        val topics = SubscriptionPlanner.targets(cfg).map { it.topic }
        assertEquals(6, topics.size)
        assertTrue(topics.contains("org/proj/tasks/human-user/inbox"))
        assertTrue(topics.contains("org/proj/groups/+/messages"))
        assertTrue(topics.contains("v2/inst-a/org%2Fproj/tasks/human-user/inbox"))
        assertTrue(topics.contains("v2/inst-b/org%2Fproj/tasks/human-user/inbox"))
        assertTrue(topics.contains("v2/inst-a/org%2Fproj/groups/+/messages"))
        assertTrue(topics.contains("v2/inst-b/org%2Fproj/groups/+/messages"))
        assertFalse(topics.any { it.contains("bad_origin") || it == "v2/#" })
    }

    @Test
    fun dualSubscribeDisabledProducesOnlyV2SteadyStateTargets() {
        val cfg = AppConfig(
            instanceId = "inst-a",
            allowedOrigins = listOf("inst-b"),
            listenNamespace = "org/proj",
            listenAgentId = "human-user",
            watchGroups = true,
            dualSubscribeLegacyV1 = false,
        )
        val targets = SubscriptionPlanner.targets(cfg)
        assertTrue(targets.isNotEmpty())
        assertTrue(targets.none { it.legacyV1 || it.topic.startsWith("org/proj/") })
        assertTrue(targets.all { it.topic.startsWith("v2/") })
        val noGroups = SubscriptionPlanner.targets(cfg.copy(watchGroups = false))
        assertTrue(noGroups.all { it.isCore && it.topic.endsWith("/inbox") })
    }

    @Test
    fun originWhitelistOrderDedupAndInvalidFilter() {
        assertEquals(
            listOf("inst-a", "inst-b", "inst-c"),
            V2Topics.allowedOriginWhitelist("inst-a", listOf("inst-b", "inst-a", "bad id", "inst-c")),
        )
    }

    @Test
    fun subAckDirectionAV1BrokerRejectsV2KeepsV1OnlineAndSubscribesRest() {
        val targets = SubscriptionPlanner.targets(
            AppConfig(instanceId = "inst-a", allowedOrigins = listOf("inst-b"), listenNamespace = "org/proj"),
        )
        val seen = mutableListOf<String>()
        val diagnostics = mutableListOf<String>()
        val summary = SubscriptionPlanner.run(
            targets,
            TopicSubscribeSeam { topic, _ ->
                seen.add(topic)
                if (topic.startsWith("v2/")) throw MqttException(0x87)
            },
        ) { target, rc, detail ->
            diagnostics.add("${target.topic}:$rc:$detail")
        }
        assertEquals(targets.size, seen.size)
        assertTrue(summary.online)
        assertTrue(summary.coreSucceeded >= 1)
        targets.filter { it.legacyV1 }.forEach { assertTrue(it.topic in summary.succeededTopics) }
        targets.filter { !it.legacyV1 }.forEach { assertEquals(0x87, summary.failedReasonCodes[it.topic]) }
        assertEquals(summary.failedReasonCodes.size, diagnostics.size)
        assertTrue(summary.succeededTopics.isNotEmpty())
    }

    @Test
    fun subAckDirectionBV2BrokerRejectsV1KeepsV2OnlineAndDiagnosticThrowSafe() {
        val targets = SubscriptionPlanner.targets(
            AppConfig(instanceId = "inst-a", allowedOrigins = listOf("inst-b"), listenNamespace = "org/proj"),
        )
        val seen = mutableListOf<String>()
        val summary = SubscriptionPlanner.run(
            targets,
            TopicSubscribeSeam { topic, _ ->
                seen.add(topic)
                if (!topic.startsWith("v2/")) throw MqttException(0x80)
            },
        ) { _, _, _ -> throw RuntimeException("诊断日志回调异常也不得中断订阅循环") }
        assertEquals(targets.size, seen.size)
        assertTrue(summary.online)
        targets.filter { it.legacyV1 }.forEach { assertEquals(0x80, summary.failedReasonCodes[it.topic]) }
        targets.filter { !it.legacyV1 }.forEach { assertTrue(it.topic in summary.succeededTopics) }
        assertTrue(SubscriptionPlanner.isAclDenied(0x80))
        assertTrue(SubscriptionPlanner.isAclDenied(0x87))
        assertFalse(SubscriptionPlanner.isAclDenied(0))
        assertFalse(SubscriptionPlanner.isAclDenied(16))
    }

    @Test
    fun subAckPartialOriginOrGroupFailureOnlineVsAllInboxFailedOfflineNoThrow() {
        val cfg = AppConfig(
            instanceId = "inst-a", allowedOrigins = listOf("inst-b"),
            listenNamespace = "public", watchGroups = true, dualSubscribeLegacyV1 = false,
        )
        val targets = SubscriptionPlanner.targets(cfg)
        val partial = SubscriptionPlanner.run(targets, TopicSubscribeSeam { topic, _ ->
            if (topic.contains("inst-a") || topic.contains("groups/")) throw MqttException(0x80)
        })
        assertTrue(partial.online)
        assertFalse(partial.hasFailures.not())

        val allInboxDenied = SubscriptionPlanner.run(targets, TopicSubscribeSeam { topic, _ ->
            if (topic.endsWith("/inbox")) throw MqttException(0x87)
        })
        assertFalse(allInboxDenied.online)
        assertEquals(targets.size, allInboxDenied.attemptedTopics.size)

        val nonMqttThrow = SubscriptionPlanner.run(targets, TopicSubscribeSeam { topic, _ ->
            if (topic == targets.first().topic) throw IllegalStateException("io")
        })
        assertEquals(-1, nonMqttThrow.failedReasonCodes[targets.first().topic])
        assertEquals(targets.size, nonMqttThrow.attemptedTopics.size)
    }

    @Test
    fun subscriptionRedAnchorSourceChecks() {
        val plannerSrc = source("src/main/java/dev/mqttagent/companion/mqtt/SubscriptionPlanner.kt")
        assertTrue(plannerSrc.contains("for (target in targets)"))
        assertTrue(plannerSrc.contains("seam.subscribe(target.topic, 1)"))
        assertTrue(plannerSrc.contains("catch (t: Exception)"))
        assertFalse(plannerSrc.contains("disconnectForcibly"))

        val clientSrc = source("src/main/java/dev/mqttagent/companion/mqtt/ReadOnlyMqttClient.kt")
        val subscribeBody = clientSrc.substringAfter("private fun subscribeAll()")
            .substringBefore("private fun handleMessage")
        assertTrue(subscribeBody.contains("SubscriptionPlanner.run"))
        assertFalse("subscribeAll 不得包含 disconnectForcibly 重连风暴路径", subscribeBody.contains("disconnectForcibly"))
        assertFalse(subscribeBody.contains("scheduleConnect"))
    }

    @Test
    fun dedupeCompositeKeysIsolateOriginsAndCoexistWithLegacy() {
        val persistence = MemoryDedupePersistence()
        val store = DedupeStore(persistence, 500)
        assertTrue(store.recordIfNew("m1", "inst-a"))
        assertTrue(store.recordIfNew("m1", "inst-b"))
        assertFalse(store.recordIfNew("m1", "inst-a"))
        assertTrue(store.contains("m1", "inst-a"))
        assertTrue(store.contains("m1", "inst-b"))
        assertEquals("inst-a:m1", DedupeStore.keyFor("m1", "inst-a"))

        assertTrue(store.recordIfNew("legacy-raw"))
        assertTrue(persistence.saved.contains("legacy-raw"))

        val restarted = DedupeStore(persistence, 500)
        assertFalse(restarted.recordIfNew("m1", "inst-a"))
        assertFalse(restarted.recordIfNew("m1", "inst-b"))
        assertFalse(restarted.recordIfNew("legacy-raw"))

        assertTrue(restarted.forget("m1"))
        assertFalse(restarted.contains("m1", "inst-a"))
        assertFalse(restarted.contains("m1", "inst-b"))
        assertTrue(restarted.contains("legacy-raw"))

        persistence.failSave = true
        assertFalse(restarted.recordIfNew("fail-key", "inst-a"))
        assertFalse(restarted.contains("fail-key", "inst-a"))
        persistence.failSave = false

        repeat(510) { restarted.recordIfNew("id-$it", "inst-a") }
        assertEquals(500, restarted.size())
        assertFalse("最老条目应被 LRU 淘汰", restarted.contains("id-0", "inst-a"))
        assertTrue("最新条目必须保留", restarted.contains("id-509", "inst-a"))
        assertTrue(restarted.recordIfNew("after-evict", "inst-b"))
    }

    @Test
    fun remoteV2GroupMentionAllIsSuppressedWhenSwitchOn() {
        val topic = v2GroupTopic("inst-b", "org/proj", "ops")
        val payload = json(
            "id" to "r-all-1", "v" to 2, "origin_instance" to "inst-b",
            "from" to "peer-a", "from_ns" to "org/proj", "room" to "ops",
            "mention_all" to true, "body" to "remote mention_all broadcast",
        )
        val result = EnvelopeFilter.classify(topic, payload, v2Cfg)
        assertEquals(EnvelopeState.Ignore, result.state)
        assertEquals("not-mentioned", result.reason)
        assertNull(result.alert)
    }

    @Test
    fun localV2GroupMentionAllAndLegacyGroupMentionAllHonorSwitch() {
        val localTopic = v2GroupTopic("inst-a", "org/proj", "ops")
        val localPayload = json(
            "id" to "l-all-1", "v" to 2, "origin_instance" to "inst-a",
            "from" to "peer-local", "from_ns" to "org/proj", "room" to "ops",
            "mention_all" to true, "body" to "local mention_all",
        )
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(localTopic, localPayload, v2Cfg).state)
        assertEquals(
            EnvelopeState.Ignore,
            EnvelopeFilter.classify(localTopic, localPayload, v2Cfg.copy(watchMentionAll = false)).state,
        )
        val legacyTopic = "org/proj/groups/ops/messages"
        val legacyPayload = json("id" to "v1-all-1", "from" to "peer-v1", "room" to "ops", "mention_all" to true, "body" to "v1 all")
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(legacyTopic, legacyPayload, v2Cfg).state)
        assertEquals(
            EnvelopeState.Ignore,
            EnvelopeFilter.classify(legacyTopic, legacyPayload, v2Cfg.copy(watchMentionAll = false)).state,
        )
    }

    @Test
    fun remoteV2GroupFullQualifiedMentionAcceptedWhileBareSeatIgnored() {
        val topic = v2GroupTopic("inst-b", "org/proj", "ops")
        val fqPayload = json(
            "id" to "r-fq-1", "v" to 2, "origin_instance" to "inst-b",
            "from" to "peer-a", "from_ns" to "org/proj", "room" to "ops",
            "mention_all" to true,
            "mentions" to org.json.JSONArray(listOf("inst-a:org/proj/human-user")),
            "body" to "explicit fq mention wins",
        )
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(topic, fqPayload, v2Cfg).state)

        val barePayload = json(
            "id" to "r-bare-1", "v" to 2, "origin_instance" to "inst-b",
            "from" to "peer-a", "from_ns" to "org/proj", "room" to "ops",
            "mention_all" to true,
            "mentions" to org.json.JSONArray(listOf("human-user")),
            "body" to "bare seat not enough for remote",
        )
        assertEquals(EnvelopeState.Ignore, EnvelopeFilter.classify(topic, barePayload, v2Cfg).state)
    }

    @Test
    fun v2SelfEchoRequiresNonBlankMatchingFromNs() {
        val inboxA = V2Topics.inboxTopic("inst-a", "org/proj", "human-user")
        val missingFromNs = json(
            "id" to "se-1", "v" to 2, "origin_instance" to "inst-a",
            "from" to "human-user", "body" to "blank from_ns must not be self-echo",
        )
        assertEquals("空 from_ns 严禁判自发吞信", EnvelopeState.Accepted, EnvelopeFilter.classify(inboxA, missingFromNs, v2Cfg).state)

        val emptyFromNs = json(
            "id" to "se-2", "v" to 2, "origin_instance" to "inst-a",
            "from" to "human-user", "from_ns" to "", "body" to "empty from_ns",
        )
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(inboxA, emptyFromNs, v2Cfg).state)

        val otherNs = json(
            "id" to "se-3", "v" to 2, "origin_instance" to "inst-a",
            "from" to "human-user", "from_ns" to "other/ns", "body" to "other ns",
        )
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(inboxA, otherNs, v2Cfg).state)

        val exactSelf = json(
            "id" to "se-4", "v" to 2, "origin_instance" to "inst-a",
            "from" to "human-user", "from_ns" to "org/proj", "body" to "real self",
        )
        val selfRes = EnvelopeFilter.classify(inboxA, exactSelf, v2Cfg)
        assertEquals(EnvelopeState.Ignore, selfRes.state)
        assertEquals("self-echo", selfRes.reason)

        val remoteSame = json(
            "id" to "se-5", "v" to 2, "origin_instance" to "inst-b",
            "from" to "human-user", "from_ns" to "org/proj", "body" to "remote peer",
        )
        val remoteTopic = V2Topics.inboxTopic("inst-b", "org/proj", "human-user")
        assertEquals(EnvelopeState.Accepted, EnvelopeFilter.classify(remoteTopic, remoteSame, v2Cfg).state)
    }

    private class MemoryDedupePersistence : DedupePersistence {
        var saved: List<String> = emptyList()
        var failSave: Boolean = false
        override fun load(): List<String> = saved
        override fun save(ids: List<String>): Boolean {
            if (failSave) return false
            saved = ids.toList()
            return true
        }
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
