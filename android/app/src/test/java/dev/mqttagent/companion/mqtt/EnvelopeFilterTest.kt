package dev.mqttagent.companion.mqtt

import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

class EnvelopeFilterTest {
    private val config = FilterConfig(
        listenNamespace = "public",
        listenAgentId = "human-user",
        watchGroups = true,
        watchMentionAll = true,
    )
    private val inbox = "public/tasks/human-user/inbox"

    private fun privateJson(
        id: String = "a1",
        from: String = "zcode-main",
        fromNs: String = "mqtt-agent",
        body: String = "hello",
        wake: Boolean = true,
        kind: String? = null,
    ): ByteArray {
        val kindPart = if (kind == null) "" else ",\"kind\":\"$kind\""
        val wakePart = if (wake) "" else ",\"wake\":false"
        return """{"id":"$id","ts":"2026-12-14T18:00:00+08:00","from":"$from","from_ns":"$fromNs","to":"human-user","body":"$body"$kindPart$wakePart}"""
            .toByteArray()
    }

    @Test
    fun acceptsNormalPrivateMessage() {
        val alert = EnvelopeFilter.filter(inbox, privateJson(), config)
        assertNotNull(alert)
        assertEquals("a1", alert!!.msgId)
        assertEquals("zcode-main", alert.sender)
        assertEquals("public", alert.namespace)
        assertEquals(false, alert.isGroup)
    }

    @Test
    fun dropsSilentAckAndSelfEcho() {
        assertNull(EnvelopeFilter.filter(inbox, privateJson(wake = false), config))
        assertNull(EnvelopeFilter.filter(inbox, privateJson(kind = "ack"), config))
        // IN-13：普通正文 ack: 前缀不再吞信，必须作为普通消息投递。
        assertEquals("ack: done", EnvelopeFilter.filter(inbox, privateJson(body = "ack: done"), config)?.bodyPreview)
        assertNull(EnvelopeFilter.filter(inbox, privateJson(from = "human-user", fromNs = "public"), config))
    }

    @Test
    fun acceptsGroupOnlyWhenMentioned() {
        val topic = "public/groups/default/messages"
        val mentioned = """{"id":"g1","from":"zcode-main","from_ns":"mqtt-agent","chat":"group","room":"default","body":"hi","mentions":["human-user"],"mention_all":false}"""
            .toByteArray()
        val alert = EnvelopeFilter.filter(topic, mentioned, config)
        assertNotNull(alert)
        assertTrue(alert!!.isGroup)
        assertEquals("default", alert.room)

        val notMentioned = """{"id":"g2","from":"zcode-main","from_ns":"mqtt-agent","chat":"group","room":"default","body":"hi","mentions":["other"],"mention_all":false}"""
            .toByteArray()
        assertNull(EnvelopeFilter.filter(topic, notMentioned, config))
    }

    @Test
    fun mentionAllHonorsSwitch() {
        val topic = "public/groups/default/messages"
        val payload = """{"id":"g3","from":"zcode-main","from_ns":"mqtt-agent","chat":"group","room":"default","body":"all","mentions":[],"mention_all":true}"""
            .toByteArray()
        assertNotNull(EnvelopeFilter.filter(topic, payload, config))
        assertNull(
            EnvelopeFilter.filter(topic, payload, config.copy(watchMentionAll = false)),
        )
        assertNull(EnvelopeFilter.filter(topic, payload, config.copy(watchGroups = false)))
    }

    @Test
    fun dropsMalformedAndWrongTopics() {
        assertNull(EnvelopeFilter.filter(inbox, "not-json".toByteArray(), config))
        assertNull(EnvelopeFilter.filter(inbox, ByteArray(0), config))
        assertNull(EnvelopeFilter.filter("public/tasks/other/inbox", privateJson(), config))
        assertNull(EnvelopeFilter.filter(inbox, privateJson(id = ""), config))
        assertNull(EnvelopeFilter.filter(inbox, privateJson(id = "bad\\nid"), config))
        assertNull(EnvelopeFilter.filter(inbox, privateJson(id = "a".repeat(129)), config))
    }

    @Test
    fun rejectsMsgIdWithRealNewlineAndLiteralBackslash() {
        val realNewline = JSONObject()
            .put("id", "bad\nid")
            .put("from", "zcode-main")
            .put("from_ns", "mqtt-agent")
            .put("body", "hello")
            .toString()
            .toByteArray()
        assertNull(EnvelopeFilter.filter(inbox, realNewline, config))
        assertNull(EnvelopeFilter.filter(inbox, privateJson(id = "bad\\\\nid"), config))
    }

    @Test
    fun supportsMultiLevelNamespace() {
        val multi = config.copy(listenNamespace = "a.b/c")
        val privateAlert = EnvelopeFilter.filter(
            "a.b/c/tasks/human-user/inbox", privateJson(), multi,
        )
        assertNotNull(privateAlert)
        assertEquals("a.b/c", privateAlert!!.namespace)
        assertEquals(false, privateAlert.isGroup)

        val groupPayload = """{"id":"g9","from":"zcode-main","from_ns":"mqtt-agent","chat":"group","room":"default","body":"hi","mentions":["human-user"]}"""
            .toByteArray()
        val groupAlert = EnvelopeFilter.filter(
            "a.b/c/groups/default/messages", groupPayload, multi,
        )
        assertNotNull(groupAlert)
        assertEquals("a.b/c", groupAlert!!.namespace)
        assertEquals("default", groupAlert.room)
        assertTrue(groupAlert.isGroup)
    }

    @Test
    fun namespaceContainingGroupsSegmentIsNotGroupChat() {
        val tricky = config.copy(listenNamespace = "a/groups/b")
        val alert = EnvelopeFilter.filter(
            "a/groups/b/tasks/human-user/inbox", privateJson(), tricky,
        )
        assertNotNull(alert)
        assertEquals(false, alert!!.isGroup)
    }

    @Test
    fun redactsPreview() {
        val alert = EnvelopeFilter.filter(
            inbox,
            privateJson(body = "password=hunter2 hello"),
            config,
        )
        assertNotNull(alert)
        assertTrue(alert!!.bodyPreview.contains("password=***"))
        assertTrue(!alert.bodyPreview.contains("hunter2"))
    }

    private fun classify(
        topic: String = inbox,
        payload: ByteArray = privateJson(),
        cfg: FilterConfig = config,
    ): EnvelopeClassification = EnvelopeFilter.classify(topic, payload, cfg)

    private fun json(vararg pairs: Pair<String, Any?>): ByteArray =
        JSONObject().apply { pairs.forEach { (k, v) -> put(k, v) } }.toString().toByteArray()

    private fun escapedIdJson(id: String): ByteArray = JSONObject()
        .put("id", id)
        .put("from", "zcode-main")
        .put("from_ns", "mqtt-agent")
        .put("body", "hello")
        .toString()
        .toByteArray()

    @Test
    fun classifyAcceptedCarriesSameAlertAsFilter() {
        val result = classify()
        assertEquals(EnvelopeState.Accepted, result.state)
        assertNotNull(result.alert)
        assertEquals("a1", result.alert!!.msgId)
        assertEquals(EnvelopeFilter.filter(inbox, privateJson(), config), result.alert)
        assertEquals("", result.reason)
    }

    @Test
    fun classifyIgnoreCoversAllLegitimateNonTargets() {
        val groupTopic = "public/groups/default/messages"
        val notMentioned = json(
            "id" to "g2", "from" to "zcode-main", "from_ns" to "mqtt-agent",
            "body" to "hi", "mentions" to listOf("other"),
        )
        val mentionAll = json(
            "id" to "g3", "from" to "zcode-main", "from_ns" to "mqtt-agent",
            "body" to "all", "mention_all" to true,
        )
        val cases = listOf(
            classify(topic = "public/tasks/other/inbox"),
            classify(payload = privateJson(wake = false)),
            classify(payload = privateJson(kind = "ack")),
            classify(topic = "public/tasks/other/inbox", payload = privateJson(wake = false)),
            classify(payload = privateJson(from = "human-user", fromNs = "public")),
            classify(topic = groupTopic, payload = notMentioned),
            classify(topic = groupTopic, payload = mentionAll, cfg = config.copy(watchMentionAll = false)),
            classify(topic = groupTopic, payload = mentionAll, cfg = config.copy(watchGroups = false)),
        )
        cases.forEach { result ->
            assertEquals(result.reason, EnvelopeState.Ignore, result.state)
            assertNull(result.alert)
        }
        assertEquals("topic-mismatch", cases[0].reason)
        assertEquals("not-mentioned", cases[5].reason)
        // IN-13：普通 ack: 正文是合法目标消息而非 Ignore 非目标。
        val ackPrefix = classify(payload = privateJson(body = "ack: done"))
        assertEquals(EnvelopeState.Accepted, ackPrefix.state)
        assertEquals("ack: done", ackPrefix.alert?.bodyPreview)
    }

    @Test
    fun classifyDropPoisonForPermanentMalformedPayloads() {
        val cases = listOf(
            ByteArray(0) to "empty-payload",
            ByteArray(64 * 1024 + 1) to "payload-too-large",
            byteArrayOf(0x7B, 0xFF.toByte(), 0x7D) to "invalid-utf8",
            "not-json".toByteArray() to "non-json",
            "[1,2,3]".toByteArray() to "non-json",
            privateJson(id = "") to "invalid-msg-id",
            escapedIdJson("bad\nid") to "invalid-msg-id",
            privateJson(id = "a".repeat(129)) to "invalid-msg-id",
        )
        cases.forEach { (payload, reason) ->
            val result = classify(payload = payload)
            assertEquals(reason, EnvelopeState.DropPoison, result.state)
            assertNull(result.alert)
            assertEquals(reason, result.reason)
            assertNull(EnvelopeFilter.filter(inbox, payload, config))
        }
    }

    @Test
    fun classifyDeferUnknownForHighVersionAndSchema() {
        val payloads = listOf(
            json("id" to "u1", "from" to "zcode-main", "from_ns" to "mqtt-agent", "body" to "f", "v" to 4),
            json("id" to "u1", "from" to "zcode-main", "from_ns" to "mqtt-agent", "body" to "f", "v" to 3),
            json("id" to "u1", "from" to "zcode-main", "from_ns" to "mqtt-agent", "body" to "f", "v" to 1.5),
            json("id" to "u1", "from" to "zcode-main", "from_ns" to "mqtt-agent", "body" to "f", "v" to "2"),
            json("id" to "u1", "from" to "zcode-main", "from_ns" to "mqtt-agent", "body" to "f", "schema" to "v2"),
            json("id" to "u1", "from" to "zcode-main", "from_ns" to "mqtt-agent", "body" to "f", "schema" to JSONObject()),
        )
        payloads.forEach { payload ->
            val result = classify(payload = payload)
            assertEquals(EnvelopeState.DeferUnknown, result.state)
            assertNull(result.alert)
            assertNull(EnvelopeFilter.filter(inbox, payload, config))
        }
        assertEquals("schema", classify(payload = payloads[4]).reason)
        assertTrue(classify(payload = payloads[0]).reason.startsWith("v="))
    }

    @Test
    fun classifyAcceptsKnownVersionsWithoutSchema() {
        val v1 = json("id" to "u2", "from" to "zcode-main", "from_ns" to "mqtt-agent", "body" to "v1", "v" to 1)
        val v0 = json("id" to "u2", "from" to "zcode-main", "from_ns" to "mqtt-agent", "body" to "v0", "v" to 0)
        assertEquals(EnvelopeState.Accepted, classify(payload = v1).state)
        assertEquals(EnvelopeState.Accepted, classify(payload = v0).state)
    }

    @Test
    fun redAnchorUnknownVersionBeatsTopicMismatchAndWakeFalse() {
        val future = json(
            "id" to "u3", "from" to "zcode-main", "from_ns" to "mqtt-agent",
            "body" to "future", "wake" to false, "v" to 3,
        )
        val wrongTopic = classify(topic = "public/tasks/other/inbox", payload = future)
        assertEquals("未知高版本不得因 topic 不符被当作 Ignore 盲 ACK", EnvelopeState.DeferUnknown, wrongTopic.state)
        val silent = classify(payload = future)
        assertEquals("未知高版本不得因 wake=false 被当作 Ignore 盲 ACK", EnvelopeState.DeferUnknown, silent.state)
        val schema = json("id" to "u4", "schema" to "next")
        assertEquals(EnvelopeState.DeferUnknown, classify(payload = schema).state)
    }

    @Test
    fun redAnchorPoisonAndIgnoreAreDistinct() {
        val invalidUtf8 = classify(payload = byteArrayOf(0x7B, 0xC3.toByte(), 0x28, 0x7D))
        assertEquals("非法 UTF-8 必须归 DropPoison 而非 DeferUnknown", EnvelopeState.DropPoison, invalidUtf8.state)
        val wrongTopic = classify(topic = "public/tasks/other/inbox")
        assertEquals("合法非目标必须归 Ignore 而非 DropPoison", EnvelopeState.Ignore, wrongTopic.state)
        val missingId = classify(payload = """{"from":"zcode-main","body":"hi"}""".toByteArray())
        assertEquals("缺 id 必须归 DropPoison", EnvelopeState.DropPoison, missingId.state)
    }

    @Test
    fun classifyIsSingleSourceAndFilterDelegates() {
        val src = source("src/main/java/dev/mqttagent/companion/mqtt/EnvelopeFilter.kt")
        assertTrue(src.contains("fun classify("))
        val filterBody = src.substringAfter("fun filter(").substringBefore("fun classify(")
        assertTrue("filter() 必须委托 classify()", filterBody.contains("classify(topic, payload, config)"))
        listOf("EnvelopeState", "Ignore", "DropPoison", "DeferUnknown", "CodingErrorAction.REPORT")
            .forEach { assertTrue("EnvelopeFilter missing $it", src.contains(it)) }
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
