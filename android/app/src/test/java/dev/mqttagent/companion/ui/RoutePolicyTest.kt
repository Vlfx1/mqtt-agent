package dev.mqttagent.companion.ui

import dev.mqttagent.companion.security.ConfigValidation
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class RoutePolicyTest {

    @Test
    fun parsesSpaceDeepLink() {
        assertEquals("public", RoutePolicy.parseDeepLink("mqttagent://space/public"))
        assertEquals("公共", RoutePolicy.parseDeepLink("mqttagent://space/%E5%85%AC%E5%85%B1"))
        assertEquals("a.b/c", RoutePolicy.parseDeepLink("mqttagent://space/a.b/c"))
        assertEquals("a.b/c", RoutePolicy.parseDeepLink("mqttagent://space/a.b%2Fc"))
    }

    @Test
    fun rejectsMalformedLinks() {
        assertNull(RoutePolicy.parseDeepLink("https://space/public"))
        assertNull(RoutePolicy.parseDeepLink("mqttagent://other/public"))
        assertNull(RoutePolicy.parseDeepLink("mqttagent://space/.."))
        assertNull(RoutePolicy.parseDeepLink("mqttagent://space/a//b"))
        assertNull(RoutePolicy.parseDeepLink("mqttagent://space/a/../b"))
        assertNull(RoutePolicy.parseDeepLink("mqttagent://space/a/./b"))
        assertNull(RoutePolicy.parseDeepLink("mqttagent://space/"))
        assertNull(RoutePolicy.parseDeepLink("mqttagent://space/a%2F..%2Fb"))
        assertNull(RoutePolicy.parseDeepLink(null))
    }

    @Test
    fun acceptsSafeWhitelistedQueryButIgnoresItForRouting() {
        assertEquals("public", RoutePolicy.parseDeepLink("mqttagent://space/public?instance=a1"))
        assertEquals(
            "a.b/c",
            RoutePolicy.parseDeepLink("mqttagent://space/a.b/c?instance=inst-1&seat=seat_2"),
        )
        assertEquals(
            "公共",
            RoutePolicy.parseDeepLink("mqttagent://space/%E5%85%AC%E5%85%B1?source=android%2Fweb"),
        )
        assertEquals(
            "public",
            RoutePolicy.parseDeepLink("mqttagent://space/public?focus=space.focus&source=android"),
        )
        assertTrue(RoutePolicy.isSafeQuery("instance=a.b_c-1:2"))
        assertTrue(RoutePolicy.isSafeQuery("instance=a%2Fb&seat=s1&focus=f1&source=web"))
    }

    @Test
    fun rejectsUnsafeQueryFragmentAndUserinfo() {
        listOf(
            "mqttagent://space/public?x=1",
            "mqttagent://space/public?instance=a&instance=b",
            "mqttagent://space/public?instance",
            "mqttagent://space/public?instance=",
            "mqttagent://space/public?instance=a=b",
            "mqttagent://space/public?instance=a%0Ab",
            "mqttagent://space/public?instance=%E5%85%AC%E5%85%B1",
            "mqttagent://space/public?instance=a%ZZ",
            "mqttagent://space/public?instance=a%26b",
            "mqttagent://space/public?instance=<x>",
            "mqttagent://space/public?",
            "mqttagent://space/public?instance=a&seat=b&focus=c&source=d&instance=e",
            "mqttagent://space/public?instance=" + "a".repeat(300),
            "mqttagent://space/public?instance=a#frag",
            "mqttagent://space/public#/space/other",
            "mqttagent://user@space/public",
            "mqttagent://user:pass@space/public",
            "mqttagent://space@evil/public",
        ).forEach { raw ->
            assertNull("必须拒绝：$raw", RoutePolicy.parseDeepLink(raw))
        }
        assertFalse(RoutePolicy.isSafeQuery("instance=a b"))
        assertFalse(RoutePolicy.isSafeQuery("instance=a&"))
        assertFalse(RoutePolicy.isSafeQuery(""))
        assertFalse(RoutePolicy.isSafeQuery("INSTANCE=a"))
        assertFalse(RoutePolicy.isSafeQuery("instance=" + "a".repeat(129)))
    }

    @Test
    fun validatorsDelegateToConfigValidationSingleSource() {
        val namespaces = listOf(
            "public", "a.b/c", "公共", "space_1", "a+b", "a#b", "a b", "a//b",
            "a/./b", "a/../b", "\$SYS", "/a", "a/", "", "a".repeat(129),
        )
        namespaces.forEach { ns ->
            assertEquals(
                "namespace 规则必须与 ConfigValidation 一致：$ns",
                ConfigValidation.namespace(ns).isSuccess,
                RoutePolicy.isValidNamespace(ns),
            )
        }
        val agents = listOf(
            "human-user", "zcode-exp", "a", "a.b_c-1", "Human-User", "-bad", "a/b",
            "a+b", "a b", "", "a".repeat(65),
        )
        agents.forEach { id ->
            assertEquals(
                "agentId 规则必须与 ConfigValidation 一致：$id",
                ConfigValidation.agentId(id).isSuccess,
                RoutePolicy.isValidAgentId(id),
            )
        }
    }

    @Test
    fun enforcesNamespaceWhitelist() {
        assertTrue(RoutePolicy.isValidNamespace("public"))
        assertTrue(RoutePolicy.isValidNamespace("team-a.b"))
        assertTrue(RoutePolicy.isValidNamespace("a.b/c"))
        assertTrue(RoutePolicy.isValidNamespace("team-a.b/ops"))
        assertFalse(RoutePolicy.isValidNamespace("a+b"))
        assertFalse(RoutePolicy.isValidNamespace("a#b"))
        assertFalse(RoutePolicy.isValidNamespace("a//b"))
        assertFalse(RoutePolicy.isValidNamespace("a/b/"))
        assertFalse(RoutePolicy.isValidNamespace("/a"))
        assertFalse(RoutePolicy.isValidNamespace("a/./b"))
        assertFalse(RoutePolicy.isValidNamespace("a/../b"))
        assertFalse(RoutePolicy.isValidNamespace(".."))
        assertFalse(RoutePolicy.isValidNamespace("\$sys"))
        assertFalse(RoutePolicy.isValidNamespace("a b"))
        assertFalse(RoutePolicy.isValidNamespace(""))
    }

    @Test
    fun enforcesAgentIdWhitelist() {
        assertTrue(RoutePolicy.isValidAgentId("human-user"))
        assertTrue(RoutePolicy.isValidAgentId("zcode-exp"))
        assertFalse(RoutePolicy.isValidAgentId("Human-User"))
        assertFalse(RoutePolicy.isValidAgentId("-bad"))
        assertFalse(RoutePolicy.isValidAgentId("a/b"))
    }

    @Test
    fun encodesHashAndDeepLinkWithoutPlus() {
        assertEquals("#/space/public", RoutePolicy.hashFor("public"))
        assertEquals("mqttagent://space/%E5%85%AC%E5%85%B1", RoutePolicy.deepLinkFor("公共"))
        assertEquals("#/space/a.b/c", RoutePolicy.hashFor("a.b/c"))
        assertEquals("mqttagent://space/a.b/c", RoutePolicy.deepLinkFor("a.b/c"))
        assertFalse(RoutePolicy.hashFor("公共").contains("+"))
    }

    @Test
    fun hotRouteScriptEncodesNamespace() {
        val script = RoutePolicy.hotRouteScript("public")
        assertTrue(script.contains("location.hash='#/space/public'"))
        assertTrue(RoutePolicy.hotRouteScript("a.b/c").contains("location.hash='#/space/a.b/c'"))
        val risky = RoutePolicy.hotRouteScript("a'b")
        assertTrue(risky.contains("#/space/a%27b"))
        assertFalse(risky.contains("a'b"))
    }

    @Test
    fun deepLinkRoundTrip() {
        val namespace = "公共"
        assertEquals(namespace, RoutePolicy.parseDeepLink(RoutePolicy.deepLinkFor(namespace)))
        assertEquals("a.b/c", RoutePolicy.parseDeepLink(RoutePolicy.deepLinkFor("a.b/c")))
        assertEquals("a.b/c", RoutePolicy.parseDeepLink("mqttagent://space/a.b%2Fc"))
    }
}
