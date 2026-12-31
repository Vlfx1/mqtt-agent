package dev.mqttagent.companion.ui

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

/**
 * PRE-10/PRE-25 红锚：
 * - 400/403 必须走 HTTP 错误覆盖层，495/496 保留证书错，5xx 保持 HTTP；
 * - MainActivity 不得回退为把 400/403 映射到 cert；
 * - WebViewPolicy 委托 ConfigValidation 单源校验；
 * - Manifest 必须声明 mqttagent://space VIEW/DEFAULT/BROWSABLE 深链入口。
 */
class HttpStatusPolicyTest {

    @Test
    fun redAnchor400And403RouteToHttpOverlayNotCert() {
        assertEquals(HttpStatusAction.HTTP, HttpStatusPolicy.classify(400))
        assertEquals(HttpStatusAction.HTTP, HttpStatusPolicy.classify(403))
        assertNotEquals("400 不得再误判为证书错", HttpStatusAction.CERT, HttpStatusPolicy.classify(400))
        assertNotEquals("403 不得再误判为证书错", HttpStatusAction.CERT, HttpStatusPolicy.classify(403))
    }

    @Test
    fun redAnchor495And496StayCertErrors() {
        assertEquals(HttpStatusAction.CERT, HttpStatusPolicy.classify(495))
        assertEquals(HttpStatusAction.CERT, HttpStatusPolicy.classify(496))
        assertNotEquals(HttpStatusAction.HTTP, HttpStatusPolicy.classify(495))
        assertNotEquals(HttpStatusAction.HTTP, HttpStatusPolicy.classify(496))
    }

    @Test
    fun keeps5xxHttpAndIgnoresOtherStatuses() {
        listOf(500, 501, 502, 503, 599).forEach {
            assertEquals("$it 应走 HTTP 错误", HttpStatusAction.HTTP, HttpStatusPolicy.classify(it))
        }
        listOf(-1, 0, 200, 301, 401, 404, 429, 499, 600).forEach {
            assertEquals("$it 不展示覆盖层", HttpStatusAction.NONE, HttpStatusPolicy.classify(it))
        }
    }

    @Test
    fun redAnchorMainActivityDelegatesToPureClassifier() {
        val main = source("src/main/java/dev/mqttagent/companion/ui/MainActivity.kt")
        assertTrue(main.contains("HttpStatusPolicy.classify(statusCode)"))
        assertTrue(main.contains("HttpStatusAction.CERT -> overlays.cert"))
        assertTrue(main.contains("HttpStatusAction.HTTP -> overlays.http"))
        assertFalse(
            "400/403 不得回退为证书错",
            main.contains("400, 403, 495, 496 -> overlays.cert"),
        )
    }

    @Test
    fun redAnchorWebViewPolicyDelegatesToConfigValidation() {
        val policy = source("src/main/java/dev/mqttagent/companion/ui/WebViewPolicy.kt")
        assertTrue(policy.contains("ConfigValidation.namespace(namespace).isSuccess"))
        assertTrue(policy.contains("ConfigValidation.agentId(agentId).isSuccess"))
        assertFalse("RoutePolicy 不得保留重复 agentId 正则", policy.contains("private val AGENT_ID"))
        listOf("MIN_MAJOR = 87", "matchesHostPort", "parseDeepLink", "IDN.toASCII")
            .forEach { assertTrue("WebViewPolicy 缺少既有标记 $it", policy.contains(it)) }
    }

    @Test
    fun redAnchorManifestDeclaresDeepLinkIntentFilter() {
        val manifest = source("src/main/AndroidManifest.xml")
        val viewFilter = manifest.substringAfter("android.intent.action.VIEW")
            .substringBefore("</intent-filter>")
        assertTrue(viewFilter.contains("android.intent.category.DEFAULT"))
        assertTrue(viewFilter.contains("android.intent.category.BROWSABLE"))
        assertTrue(viewFilter.contains("android:scheme=\"mqttagent\""))
        assertTrue(viewFilter.contains("android:host=\"space\""))
        val mainActivity = manifest.substringAfter("<activity")
            .substringBefore("</activity>")
        assertTrue(mainActivity.contains("android:exported=\"true\""))
        assertTrue(mainActivity.contains("android.intent.action.MAIN"))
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
