package dev.mqttagent.companion.ui

import dev.mqttagent.companion.core.IncomingAlert
import dev.mqttagent.companion.notify.AlertNotifier
import dev.mqttagent.companion.notify.NotificationChannels
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File
import java.net.URLDecoder
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

class V2DeepLinkAndWebViewIsolationTest {

    @Test
    fun seatDeepLinkParsesFullTupleAndProducesWebUiSpaceHash() {
        val raw = "mqttagent://v2/seat?instance=inst-a&ns=org%2Fproj&seat=human-user"
        val route = RoutePolicy.parseRoute(raw)
        assertNotNull(route)
        assertEquals("org/proj", route!!.namespace)
        assertEquals("inst-a", route.instance)
        assertEquals("human-user", route.seat)
        assertNull(route.room)
        assertFalse(route.isGroup)
        assertEquals("org/proj", RoutePolicy.parseDeepLink(raw))
        assertEquals("#/i/inst-a/space?ns=org%2Fproj", RoutePolicy.hashFor(route.instance!!, route.namespace, route.room))
    }

    @Test
    fun groupDeepLinkParsesMultiSegmentNsAndProducesWebUiGroupHash() {
        val raw = "mqttagent://v2/group?instance=inst-b&ns=a%2Fb&room=ops"
        val route = RoutePolicy.parseRoute(raw)
        assertNotNull(route)
        assertEquals("a/b", route!!.namespace)
        assertEquals("inst-b", route.instance)
        assertEquals("ops", route.room)
        assertTrue(route.isGroup)
        assertEquals("#/i/inst-b/group?ns=a%2Fb&room=ops", RoutePolicy.hashFor("inst-b", "a/b", "ops"))
    }

    @Test
    fun crossSlotHashVectorsExactMatchAndQueryRoundTrip() {
        val vectors = listOf(
            Triple("inst-a", "public", null) to "#/i/inst-a/space?ns=public",
            Triple("inst-a", "org/proj", null) to "#/i/inst-a/space?ns=org%2Fproj",
            Triple("inst-b", "a/b/c", "ops") to "#/i/inst-b/group?ns=a%2Fb%2Fc&room=ops",
        )
        for ((input, expectedHash) in vectors) {
            val (iid, ns, room) = input
            val actual = RoutePolicy.hashFor(iid, ns, room)
            assertEquals(expectedHash, actual)
            // 模拟 T2 WebUI URLSearchParams 对 query 参数的解码往返一致
            val query = actual.substringAfter('?')
            val params = query.split('&').associate { part ->
                val kv = part.split('=', limit = 2)
                kv[0] to URLDecoder.decode(kv[1], StandardCharsets.UTF_8.name())
            }
            assertEquals(ns, params["ns"])
            if (room != null) assertEquals(room, params["room"])
        }
    }

    @Test
    fun v2DeepLinkRejectsMissingDuplicateUnknownMalformedAndInjection() {
        val bad = listOf(
            "mqttagent://v2/seat?instance=inst-a&ns=public",
            "mqttagent://v2/seat?instance=inst-a&seat=human-user",
            "mqttagent://v2/seat?ns=public&seat=human-user",
            "mqttagent://v2/group?instance=inst-a&ns=public",
            "mqttagent://v2/group?instance=inst-a&ns=public&room=ops&extra=1",
            "mqttagent://v2/seat?instance=inst-a&instance=inst-b&ns=public&seat=s1",
            "mqttagent://v2/seat?instance=inst-a&ns=public&ns=other&seat=s1",
            "mqttagent://v2/seat?instance=BAD_ID&ns=public&seat=human-user",
            "mqttagent://v2/seat?instance=a&ns=public&seat=human-user",
            "mqttagent://v2/seat?instance=inst-a&ns=a%2F%2Fb&seat=human-user",
            "mqttagent://v2/seat?instance=inst-a&ns=a%2Fb&seat=Human",
            "mqttagent://v2/seat?instance=inst-a&ns=a+b&seat=human-user",
            "mqttagent://v2/seat?instance=inst-a&ns=..&seat=human-user",
            "mqttagent://v2/group?instance=inst-a&ns=public&room=BadRoom",
            "mqttagent://v2/group?instance=inst-a&ns=public&room=a%2Fb",
            "mqttagent://v2/seat?instance=inst-a&ns=public&seat=human-user#frag",
            "mqttagent://user@mqttagent/v2/seat?instance=inst-a&ns=public&seat=human-user",
            "mqttagent://user@v2/seat?instance=inst-a&ns=public&seat=human-user",
            "mqttagent://v2:1234/seat?instance=inst-a&ns=public&seat=human-user",
            "mqttagent://v2/seat?instance=inst%ZZ&ns=public&seat=human-user",
            "mqttagent://v2/seat/extra?instance=inst-a&ns=public&seat=human-user",
            "mqttagent://v2/other?instance=inst-a&ns=public&seat=human-user",
            "mqttagent://i/inst-a/space?ns=public",
            "mqttagent://v2/seat?instance=inst-a&ns=%3Cx%3E&seat=human-user",
        )
        for (raw in bad) {
            assertNull("必须拒绝深链：$raw", RoutePolicy.parseRoute(raw))
            assertNull("parseDeepLink 也必须拒绝：$raw", RoutePolicy.parseDeepLink(raw))
        }
    }

    @Test
    fun legacySpaceDeepLinkAndSingleArgHashRemainCompatible() {
        assertEquals("public", RoutePolicy.parseDeepLink("mqttagent://space/public"))
        assertEquals("a.b/c", RoutePolicy.parseDeepLink("mqttagent://space/a.b%2Fc"))
        assertEquals("公共", RoutePolicy.parseDeepLink("mqttagent://space/%E5%85%AC%E5%85%B1"))
        assertEquals("public", RoutePolicy.parseDeepLink("mqttagent://space/public?instance=a1"))
        assertNull(RoutePolicy.parseRoute("mqttagent://space/public?x=1"))
        assertEquals("#/space/public", RoutePolicy.hashFor("public"))
        assertTrue(RoutePolicy.hotRouteScript("public").contains("location.hash='#/space/public'"))
    }

    @Test
    fun hashForValidatesArgumentsAndHotRouteScriptEscapesJs() {
        assertTrue(runCatching { RoutePolicy.hashFor("BAD_ID", "public") }.isFailure)
        assertTrue(runCatching { RoutePolicy.hashFor("inst-a", "bad ns") }.isFailure)
        assertTrue(runCatching { RoutePolicy.hashFor("inst-a", "public", "Bad Room") }.isFailure)
        val script = RoutePolicy.hotRouteScript("inst-a", "a'b")
        assertFalse(script.contains("a'b"))
        assertTrue(script.contains("a%27b"))
    }

    @Test
    fun notificationIdsExactSha256FormulaRangeAndReservedAvoidance() {
        val samples = listOf(
            "same-id" to "inst-a",
            "same-id" to "inst-b",
            "m1" to "inst-a",
            "m2" to "local",
        )
        for ((msg, origin) in samples) {
            val id = AlertNotifier.notificationIdFor(msg, origin)
            val h = MessageDigest.getInstance("SHA-256").digest("$origin:$msg".toByteArray(Charsets.UTF_8))
            val u32 = ((h[0].toLong() and 0xFFL) shl 24) or
                ((h[1].toLong() and 0xFFL) shl 16) or
                ((h[2].toLong() and 0xFFL) shl 8) or
                (h[3].toLong() and 0xFFL)
            val expected = (10_000L + (u32 % (2_147_483_647L - 1024L - 10_000L + 1L))).toInt()
            assertEquals(expected, id)
            assertTrue(id in 10_000..(Int.MAX_VALUE - 1024))
            assertFalse(id in listOf(1, 2, NotificationChannels.KEEPALIVE_NOTIFICATION_ID, NotificationChannels.ALERTS_SUMMARY_ID, NotificationChannels.LOCAL_TEST_ID))
            assertEquals(id, AlertNotifier.notificationIdFor(msg, origin))
        }
        assertNotEquals(
            AlertNotifier.notificationIdFor("same-id", "inst-a"),
            AlertNotifier.notificationIdFor("same-id", "inst-b"),
        )
        assertEquals(
            AlertNotifier.NOTIFICATION_ID_FLOOR,
            10_000,
        )
        assertEquals(Int.MAX_VALUE - 1024, AlertNotifier.NOTIFICATION_ID_UPPER_INCLUSIVE)
    }

    @Test
    fun deepLinkRequestCodesDistinctForDistinctTuples() {
        val links = (0 until 20).map {
            AlertNotifier.seatDeepLink("inst-$it", "org/proj", "seat-$it")
        } + (0 until 20).map {
            AlertNotifier.groupDeepLink("inst-$it", "a/b", "room-$it")
        }
        assertEquals(links.size, links.toSet().size)
        val codes = links.map { AlertNotifier.deepLinkRequestCode(it) }
        assertEquals(codes.size, codes.toSet().size)
        links.forEach { link ->
            val parsed = RoutePolicy.parseRoute(link)
            assertNotNull(parsed)
            assertTrue(link.startsWith("mqttagent://v2/"))
        }
    }

    @Test
    fun alertDeepLinksMatchFrozenFormatAndRoundTripThroughRoutePolicy() {
        val groupAlert = IncomingAlert(
            msgId = "g1", namespace = "org/proj", sender = "peer", room = "ops", isGroup = true,
            bodyPreview = "hi", originInstance = "inst-b", targetSeat = "human-user",
        )
        val gLink = AlertNotifier.deepLinkForAlert(groupAlert)
        assertEquals("mqttagent://v2/group?instance=inst-b&ns=org%2Fproj&room=ops", gLink)
        val gRoute = RoutePolicy.parseRoute(gLink)!!
        assertEquals("inst-b", gRoute.instance)
        assertEquals("org/proj", gRoute.namespace)
        assertEquals("ops", gRoute.room)

        val dmAlert = IncomingAlert(
            msgId = "d1", namespace = "public", sender = "peer", isGroup = false,
            bodyPreview = "hi", originInstance = "inst-a", targetSeat = "human-user",
        )
        val dLink = AlertNotifier.deepLinkForAlert(dmAlert)
        assertEquals("mqttagent://v2/seat?instance=inst-a&ns=public&seat=human-user", dLink)
        assertEquals("inst-a", RoutePolicy.parseRoute(dLink)?.instance)

        assertEquals("mqttagent://space/public", AlertNotifier.spaceDeepLink("public"))
        assertEquals("mqttagent://space/a%20b", AlertNotifier.spaceDeepLink("a b"))
    }

    @Test
    fun notifierSourceWiresFullTuplePendingIntentAndCrossInstanceId() {
        val src = source("src/main/java/dev/mqttagent/companion/notify/AlertNotifier.kt")
        assertTrue(src.contains("notificationIdFor(alert.msgId, alert.originInstance)"))
        assertTrue(src.contains("putExtra(RouteConstants.EXTRA_TARGET_INSTANCE"))
        assertTrue(src.contains("putExtra(RouteConstants.EXTRA_TARGET_SPACE"))
        assertTrue(src.contains("putExtra(RouteConstants.EXTRA_TARGET_ROOM"))
        assertTrue(src.contains("data = Uri.parse(link)"))
        assertTrue(src.contains("deepLinkRequestCode(link)"))
        assertTrue(src.contains("PendingIntent.FLAG_IMMUTABLE"))
        assertFalse(src.contains("BroadcastReceiver"))
    }

    @Test
    fun manifestKeepsFirstSpaceViewFilterAndAddsV2ViewFilter() {
        val manifest = source("src/main/AndroidManifest.xml")
        val firstView = manifest.substringAfter("android.intent.action.VIEW").substringBefore("</intent-filter>")
        assertTrue(firstView.contains("android:host=\"space\""))
        assertFalse(firstView.contains("android:host=\"v2\""))
        val afterFirst = manifest.substringAfter("</intent-filter>")
        assertTrue(afterFirst.contains("android.intent.action.VIEW"))
        assertTrue(afterFirst.contains("android:host=\"v2\""))
        assertTrue(afterFirst.contains("android:scheme=\"mqttagent\""))
    }

    @Test
    fun originPolicyIpv6AndPerInstanceCookieCertIsolationPolicy() {
        val v6 = OriginPolicy.parseServerOrigin("https://[2001:db8::1]:8443")
        assertNotNull(v6)
        assertEquals("2001:db8::1", v6!!.host)
        assertEquals(8443, v6.port)
        assertEquals("https://[2001:db8::1]:8443", OriginPolicy.format(v6))
        assertEquals("https://[2001:db8::1]", OriginPolicy.format(OriginPolicy.parseServerOrigin("https://[2001:db8::1]")!!))
        assertTrue(OriginPolicy.matchesHostPort(v6, "2001:db8::1", 8443))
        assertFalse(OriginPolicy.matchesHostPort(v6, "2001:db8::1", 443))
        assertNull(OriginPolicy.parseServerOrigin("https://[::1"))

        assertTrue(WebViewInstancePolicy.sharesCookieContext("https://a.example", "https://a.example/x"))
        assertFalse(WebViewInstancePolicy.sharesCookieContext("https://a.example", "https://b.example"))
        assertFalse(WebViewInstancePolicy.sharesCookieContext("https://a.example", "https://a.example:8443"))
        assertTrue(WebViewInstancePolicy.allowsCertForInstance("https://a.example:8443", "a.example", 8443))
        assertFalse(WebViewInstancePolicy.allowsCertForInstance("https://a.example:8443", "b.example", 8443))
        assertFalse(WebViewInstancePolicy.INTERCEPT_AND_REISSUE_REQUESTS)
        assertFalse(WebViewInstancePolicy.INJECT_CUSTOM_CAPABILITY_HEADERS)
    }

    @Test
    fun webViewGuardNeverReissuesRequestsOrInjectsCapabilityHeaders() {
        val guardSrc = source("src/main/java/dev/mqttagent/companion/ui/WebViewGuard.kt")
        assertFalse(guardSrc.contains("openConnection"))
        assertFalse(guardSrc.contains("HttpURLConnection"))
        assertFalse(guardSrc.contains("X-MqttAgent-Client"))
        val intercept = guardSrc.substringAfter("override fun shouldInterceptRequest")
            .substringBefore("override fun onReceivedError")
        assertTrue(intercept.contains("return null"))
        assertFalse(intercept.contains("request.proceed"))
    }

    @Test
    fun settingsDualSubscribeSwitchAndActiveInstanceSelectorWired() {
        val xml = source("src/main/res/layout/activity_settings.xml")
        assertTrue(xml.contains("@+id/dualSubscribeSwitch"))
        assertTrue(xml.contains("@+id/activeInstanceSpinner"))
        val form = source("src/main/java/dev/mqttagent/companion/ui/SettingsConfigForm.kt")
        assertTrue(form.contains("binding.dualSubscribeSwitch.isChecked = config.dualSubscribeLegacyV1"))
        assertTrue(form.contains("dualSubscribeLegacyV1 = binding.dualSubscribeSwitch.isChecked"))
        val settings = source("src/main/java/dev/mqttagent/companion/ui/SettingsActivity.kt")
        assertTrue(settings.contains("setActiveInstanceId"))
        val manifestGradle = source("build.gradle.kts")
        assertTrue(manifestGradle.contains("versionCode = 5"))
        assertTrue(manifestGradle.contains("versionName = \"2.0.0\""))
    }

    @Test
    fun remoteOriginNotificationRouteSeparatesLocalCertSlotFromRouteInstance() {
        val cfg = dev.mqttagent.companion.core.AppConfig(
            serverOrigin = "https://a.example",
            mqttUsername = "ua",
            instanceId = "inst-a",
            activeInstanceId = "inst-a",
            instances = listOf(
                dev.mqttagent.companion.core.InstanceConfig(instanceId = "inst-a", serverOrigin = "https://a.example", mqttUsername = "ua"),
                dev.mqttagent.companion.core.InstanceConfig(instanceId = "inst-b", serverOrigin = "https://b.example", mqttUsername = "ub"),
            ),
        )
        val remotePlan = WebViewInstancePolicy.resolveSession(cfg, "inst-remote")
        assertEquals("未配置远端 origin 必须回落当前活动本地 profile 证书/origin 槽", "inst-a", remotePlan.localProfileInstanceId)
        assertEquals("inst-remote", remotePlan.routeInstanceId)
        assertEquals("https://a.example", remotePlan.origin)
        assertEquals("https://a.example/mqtt-agent/", remotePlan.rootUrl)
        val hash = RoutePolicy.hashFor(remotePlan.routeInstanceId, "org/proj", null)
        assertEquals("#/i/inst-remote/space?ns=org%2Fproj", hash)

        val localBPlan = WebViewInstancePolicy.resolveSession(cfg, "inst-b")
        assertEquals("inst-b", localBPlan.localProfileInstanceId)
        assertEquals("https://b.example", localBPlan.origin)
        assertEquals("inst-b", WebViewInstancePolicy.activeLocalProfileId(cfg.copy(activeInstanceId = "inst-b")))

        val store = dev.mqttagent.companion.security.ConfigStore(
            dev.mqttagent.companion.security.MemoryKeyValueStore(),
            dev.mqttagent.companion.security.MemoryFileStore(),
            dev.mqttagent.companion.security.KeystoreCrypto(dev.mqttagent.companion.security.FakeSecretKeyProvider()),
        )
        cfg.instances.forEach { store.saveInstanceConfig(it) }
        store.setActiveInstanceId("inst-a")
        val storePlan = WebViewInstancePolicy.resolveSession(store.loadConfig(), "inst-remote")
        assertEquals("inst-a", storePlan.localProfileInstanceId)
        assertEquals(storePlan.origin, store.forInstance(storePlan.localProfileInstanceId).loadConfig().serverOrigin)

        val src = source("src/main/java/dev/mqttagent/companion/ui/MainActivity.kt")
        assertTrue(src.contains("profileFor(activeWebInstanceId)"))
        assertTrue(src.contains("loadClientCertMaterialFor(iid)"))
        assertTrue(src.contains("activeWebInstanceId = plan.localProfileInstanceId"))
        assertTrue(src.contains("WebViewInstancePolicy.resolveSession(config, target.instance)"))
    }

    @Test
    fun activeInstanceSwitchClearsSessionCookiesAndWiresHotSwitch() {
        assertTrue(WebViewInstancePolicy.shouldClearWebSession("inst-a", "https://a.example", "inst-b", "https://b.example"))
        assertFalse(WebViewInstancePolicy.shouldClearWebSession("inst-a", "https://a.example", "inst-a", "https://a.example"))
        assertTrue(WebViewInstancePolicy.shouldClearWebSession("inst-a", "https://a.example", "inst-a", "https://a.example:8443"))

        val src = source("src/main/java/dev/mqttagent/companion/ui/MainActivity.kt")
        assertTrue(src.contains("WebView.clearClientCertPreferences(null)"))
        assertTrue(src.contains("CookieManager.getInstance().removeAllCookies(null)"))
        assertTrue(src.contains("WebViewInstancePolicy.shouldClearWebSession("))
        assertTrue(src.contains("WebViewInstancePolicy.activeLocalProfileId"))

        val settings = source("src/main/java/dev/mqttagent/companion/ui/SettingsActivity.kt")
        assertTrue(settings.contains("AppContainer.mqttEngine.setActiveInstance(selected)"))
        assertTrue(settings.contains("setActiveInstanceId(selected)"))
        assertTrue(settings.contains("form.load()"))
        assertTrue(settings.contains("certController.refreshMeta()"))
        assertFalse(WebViewInstancePolicy.INTERCEPT_AND_REISSUE_REQUESTS)
    }

    @Test
    fun settingsFormRepoDynamicallyResolvesCurrentActiveInstanceScope() {
        val store = dev.mqttagent.companion.security.ConfigStore(
            dev.mqttagent.companion.security.MemoryKeyValueStore(),
            dev.mqttagent.companion.security.MemoryFileStore(),
            dev.mqttagent.companion.security.KeystoreCrypto(dev.mqttagent.companion.security.FakeSecretKeyProvider()),
        )
        store.saveInstanceConfig(dev.mqttagent.companion.core.InstanceConfig(instanceId = "inst-a", serverOrigin = "https://a.example", mqttUsername = "ua"))
        store.saveInstanceConfig(dev.mqttagent.companion.core.InstanceConfig(instanceId = "inst-b", serverOrigin = "https://b.example", mqttUsername = "ub"))
        store.setActiveInstanceId("inst-a")
        val seenScopes = mutableListOf<String>()
        val formStore = dev.mqttagent.companion.ui.SettingsInstanceFormStore(store) { id ->
            seenScopes.add(id)
            store.forInstance(id)
        }
        formStore.activeScopedRepo()
        store.setActiveInstanceId("inst-b")
        val repoAfterSwitch = formStore.activeScopedRepo()
        assertEquals(listOf("inst-a", "inst-b"), seenScopes)
        assertEquals("https://b.example", repoAfterSwitch.loadConfig().serverOrigin)

        val formSrc = source("src/main/java/dev/mqttagent/companion/ui/SettingsConfigForm.kt")
        assertTrue(formSrc.contains("private val repo: ConfigRepository get() = formStore.activeScopedRepo()"))
        val pwIdx = formSrc.indexOf("repo.saveMqttPassword(chars)")
        val cfgIdx = formSrc.indexOf("repo.saveConfig(config)")
        assertTrue(pwIdx >= 0 && cfgIdx > pwIdx)
    }

    @Test
    fun groupAlertWithNonV2RoomFallsBackSafelyWithoutLosingAlert() {
        val upperRoom = IncomingAlert(
            msgId = "g-upper", namespace = "public", sender = "peer", room = "OpsRoom",
            isGroup = true, bodyPreview = "hi", originInstance = "inst-a", targetSeat = "human-user",
        )
        val link1 = AlertNotifier.deepLinkForAlert(upperRoom)
        assertEquals("mqttagent://space/public", link1)
        assertEquals("public", RoutePolicy.parseRoute(link1)?.namespace)

        val weirdRoom = upperRoom.copy(room = "Ops Room#2")
        val link2 = AlertNotifier.deepLinkForAlert(weirdRoom)
        assertEquals(AlertNotifier.spaceDeepLink("public"), link2)

        val badOrigin = upperRoom.copy(room = "ops", originInstance = "INVALID_ORIGIN")
        assertEquals(AlertNotifier.spaceDeepLink("public"), AlertNotifier.deepLinkForAlert(badOrigin))

        val badDmSeat = IncomingAlert(
            msgId = "d-bad", namespace = "public", sender = "Bad Seat!", isGroup = false,
            bodyPreview = "x", originInstance = "inst-a", targetSeat = "",
        )
        assertEquals(AlertNotifier.spaceDeepLink("public"), AlertNotifier.deepLinkForAlert(badDmSeat))

        val legal = upperRoom.copy(room = "ops")
        assertEquals("mqttagent://v2/group?instance=inst-a&ns=public&room=ops", AlertNotifier.deepLinkForAlert(legal))

        val src = source("src/main/java/dev/mqttagent/companion/notify/AlertNotifier.kt")
        assertTrue(src.contains("return precise ?: spaceDeepLink(alert.namespace)"))
        assertTrue(src.contains("val safeRoom ="))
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
