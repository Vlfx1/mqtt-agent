package dev.mqttagent.companion.ui

import android.annotation.SuppressLint
import android.content.Intent
import android.net.Uri
import android.os.Bundle
import android.provider.Settings
import android.view.View
import android.view.ViewGroup
import android.webkit.CookieManager
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.Toast
import androidx.activity.OnBackPressedCallback
import androidx.activity.enableEdgeToEdge
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.core.view.isVisible
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.lifecycleScope
import androidx.lifecycle.repeatOnLifecycle
import androidx.webkit.WebSettingsCompat
import androidx.webkit.WebViewCompat
import androidx.webkit.WebViewFeature
import dev.mqttagent.companion.BuildConfig
import dev.mqttagent.companion.R
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.RouteConstants
import dev.mqttagent.companion.databinding.ActivityMainBinding
import dev.mqttagent.companion.notify.AlertNotifier
import kotlinx.coroutines.launch

/**
 * 批 41 T3：443 mTLS WebUI 主屏（IN-13 多实例 origin / 证书 / 路由隔离）。
 * 全屏 WebView + 原生 Insets + 每实例同源客户端证书 + v2/旧深链路由 + 原生分类错误覆盖层。
 */
class MainActivity : AppCompatActivity(), WebViewGuard.Listener {

    private lateinit var binding: ActivityMainBinding
    private lateinit var guard: WebViewGuard
    private lateinit var overlays: MainOverlayController
    private var pageLoaded = false
    private var pendingRoute: String? = null
    private var pendingRoom: String? = null
    private var pendingInstance: String? = null
    private var activeWebInstanceId: String? = null
    private var activeRouteInstanceId: String? = null
    private var activeWebOrigin: String? = null
    private var lastConfigActiveLocalId: String? = null
    private var observedRevision = -1L
    private var lastCanDeliverAlerts = false

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()
        binding = ActivityMainBinding.inflate(layoutInflater)
        setContentView(binding.root)
        InsetsHelper.apply(binding.root)
        overlays = MainOverlayController(this, binding, object : MainOverlayController.Actions {
            override fun openSettings() = this@MainActivity.openSettings()
            override fun openWebViewInfo() = this@MainActivity.openWebViewInfo()
            override fun retry() = loadWebUi(clearCache = false)
        })
        observedRevision = AppStateBus.configRevision.value
        lastCanDeliverAlerts = AlertNotifier.canDeliverAlerts(this)
        setupWebView()
        binding.settingsButton.setOnClickListener { openSettings() }
        binding.reloadButton.setOnClickListener { loadWebUi(clearCache = true) }
        binding.pauseBanner.setOnClickListener {
            runCatching { AppContainer.serviceBridge.openNotificationSettings(this) }
        }
        onBackPressedDispatcher.addCallback(this, object : OnBackPressedCallback(true) {
            override fun handleOnBackPressed() = handleBack()
        })
        observeConfigRevision()
        observeNotificationPause()
        handleIntent(intent)
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        handleIntent(intent)
    }

    @SuppressLint("SetJavaScriptEnabled")
    @Suppress("DEPRECATION")
    private fun setupWebView() {
        val webView = binding.webView
        val settings = webView.settings
        settings.javaScriptEnabled = true
        settings.domStorageEnabled = true
        settings.mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
        settings.allowFileAccess = false
        settings.allowContentAccess = false
        settings.allowFileAccessFromFileURLs = false
        settings.allowUniversalAccessFromFileURLs = false
        settings.javaScriptCanOpenWindowsAutomatically = false
        settings.setSupportMultipleWindows(false)
        settings.mediaPlaybackRequiresUserGesture = true
        settings.useWideViewPort = true
        settings.loadWithOverviewMode = true
        settings.builtInZoomControls = false
        settings.displayZoomControls = false
        settings.saveFormData = false
        if (WebViewFeature.isFeatureSupported(WebViewFeature.ALGORITHMIC_DARKENING)) {
            WebSettingsCompat.setAlgorithmicDarkeningAllowed(settings, false)
        }
        webView.importantForAutofill = View.IMPORTANT_FOR_AUTOFILL_NO_EXCLUDE_DESCENDANTS
        webView.isSaveEnabled = false
        webView.setBackgroundColor(ContextCompat.getColor(this, R.color.app_background))
        val cookies = CookieManager.getInstance()
        cookies.setAcceptCookie(true)
        cookies.setAcceptThirdPartyCookies(webView, false)
        WebView.setWebContentsDebuggingEnabled(BuildConfig.DEBUG)
        guard = WebViewGuard(
            applicationContext,
            originProvider = {
                runCatching {
                    val cfg = AppContainer.configRepository.loadConfig()
                    cfg.profileFor(activeWebInstanceId).serverOrigin.ifBlank { cfg.serverOrigin }
                }.getOrNull()
            },
            certProvider = {
                runCatching {
                    val repo = AppContainer.configRepository
                    val iid = activeWebInstanceId ?: WebViewInstancePolicy.activeLocalProfileId(repo.loadConfig())
                    repo.loadClientCertMaterialFor(iid)
                }.getOrNull()
            },
            listener = this,
        )
        webView.webViewClient = guard
    }

    private fun observeConfigRevision() {
        lifecycleScope.launch {
            repeatOnLifecycle(Lifecycle.State.STARTED) {
                AppStateBus.configRevision.collect { revision ->
                    if (observedRevision < 0L) {
                        observedRevision = revision
                    } else if (revision != observedRevision) {
                        observedRevision = revision
                        // M-29：同次消费挂起 reload 信号，避免 onResume 再 loadWebUi 一次。
                        val pending = WebViewReloadSignal.consumePending()
                        loadWebUi(clearCache = pending?.clearCache ?: true)
                    }
                }
            }
        }
    }

    private fun observeNotificationPause() {
        lifecycleScope.launch {
            repeatOnLifecycle(Lifecycle.State.STARTED) {
                launch {
                    AppStateBus.notificationPaused.collect { paused ->
                        binding.pauseBanner.isVisible = paused
                    }
                }
                launch {
                    AppStateBus.notificationPauseReason.collect { reason ->
                        binding.pauseBanner.text =
                            reason.ifBlank { getString(R.string.notification_paused_hint) }
                    }
                }
            }
        }
    }

    /** M-09：仅当可投递性 false→true（或暂停态已恢复）时触发一次重连补投。 */
    private fun resumeAlertsIfDeliverable() {
        val canDeliver = AlertNotifier.canDeliverAlerts(this)
        val transitioned = !lastCanDeliverAlerts && canDeliver
        if (canDeliver && (transitioned || AppStateBus.notificationPaused.value)) {
            AppStateBus.updateNotificationPause(false)
            AppContainer.serviceBridge.restartService(this)
        }
        lastCanDeliverAlerts = canDeliver
    }

    private fun applyPendingReloads() {
        val request = WebViewReloadSignal.consumePending()
        val revision = AppStateBus.configRevision.value
        if (request != null) {
            observedRevision = revision
            loadWebUi(clearCache = request.clearCache)
            return
        }
        val activeNow = loadConfigOrNull()?.let { WebViewInstancePolicy.activeLocalProfileId(it) }
        if (revision != observedRevision) {
            observedRevision = revision
            loadWebUi(clearCache = true)
        } else if (lastConfigActiveLocalId != null && lastConfigActiveLocalId != activeNow) {
            loadWebUi(clearCache = true)
        }
    }

    private fun handleIntent(intent: Intent?) {
        if (intent == null) {
            if (!isPageReady()) loadWebUi(clearCache = false)
            return
        }
        if (intent.getBooleanExtra(RouteConstants.EXTRA_OPEN_SETTINGS, false)) {
            openSettings()
            return
        }
        val extraNs = intent.getStringExtra(RouteConstants.EXTRA_TARGET_SPACE)
        val target: RouteTarget? = if (extraNs != null) {
            RouteTarget(
                namespace = extraNs,
                instance = intent.getStringExtra(RouteConstants.EXTRA_TARGET_INSTANCE),
                room = intent.getStringExtra(RouteConstants.EXTRA_TARGET_ROOM)?.takeIf { it.isNotBlank() },
            )
        } else {
            RoutePolicy.parseRoute(intent.dataString)
        }
        if (target != null) {
            routeTo(target)
        } else if (!isPageReady()) {
            loadWebUi(clearCache = false)
        }
    }

    private fun routeTo(namespace: String) {
        routeTo(RouteTarget(namespace = namespace))
    }

    private fun routeTo(target: RouteTarget) {
        if (!RoutePolicy.isValidNamespace(target.namespace) ||
            (target.room != null && !RoutePolicy.isValidRoom(target.room)) ||
            (target.instance != null && !RoutePolicy.isValidInstanceId(target.instance))
        ) {
            toast(getString(R.string.route_invalid))
            return
        }
        val config = loadConfigOrNull()
        if (config == null || !config.isConfigured) {
            pendingRoute = target.namespace
            pendingRoom = target.room
            pendingInstance = target.instance
            overlays.setup()
            return
        }
        val plan = WebViewInstancePolicy.resolveSession(config, target.instance)
        if (isPageReady() && activeWebInstanceId == plan.localProfileInstanceId &&
            activeWebOrigin == plan.origin
        ) {
            activeRouteInstanceId = plan.routeInstanceId
            binding.webView.evaluateJavascript(
                RoutePolicy.hotRouteScript(plan.routeInstanceId, target.namespace, target.room),
                null,
            )
        } else {
            pendingRoute = target.namespace
            pendingRoom = target.room
            pendingInstance = target.instance
            loadWebUi(clearCache = false)
        }
    }

    private fun loadWebUi(clearCache: Boolean) {
        val config = loadConfigOrNull()
        if (config == null || !config.isConfigured) {
            overlays.setup()
            return
        }
        val version = currentWebViewVersion()
        if (!WebViewGate.isSupported(version)) {
            overlays.version(version)
            return
        }
        overlays.hide()
        val configActiveId = WebViewInstancePolicy.activeLocalProfileId(config)
        val activeChanged = lastConfigActiveLocalId != null && lastConfigActiveLocalId != configActiveId
        lastConfigActiveLocalId = configActiveId
        // 活动实例变化时清掉旧本地视图引用，重解本地 profile 槽；显式深链在途时保留其目标来源。
        val requestedInstance = if (activeChanged && pendingRoute == null) {
            null
        } else {
            pendingInstance ?: activeRouteInstanceId
        }
        val plan = WebViewInstancePolicy.resolveSession(config, requestedInstance)
        val clearSession = activeChanged || WebViewInstancePolicy.shouldClearWebSession(
            activeWebInstanceId, activeWebOrigin, plan.localProfileInstanceId, plan.origin,
        )
        if (clearSession || clearCache) clearWebSessionState()
        val route = pendingRoute
        val room = pendingRoom
        pendingRoute = null
        pendingRoom = null
        pendingInstance = null
        activeWebInstanceId = plan.localProfileInstanceId
        activeRouteInstanceId = plan.routeInstanceId
        activeWebOrigin = plan.origin
        val fragment = if (route == null && !clearSession) currentFragment() else null
        val url = when {
            route != null && RoutePolicy.isValidInstanceId(plan.routeInstanceId) ->
                plan.rootUrl + RoutePolicy.hashFor(plan.routeInstanceId, route, room)
            route != null -> plan.rootUrl + RoutePolicy.hashFor(route)
            fragment != null -> plan.rootUrl + fragment
            else -> plan.rootUrl
        }
        binding.webView.loadUrl(url)
    }

    /** P1-4 / D-7=A1：仅清理本地 Cookie 与客户端证书偏好缓存，零请求拦截重发。 */
    private fun clearWebSessionState() {
        runCatching { CookieManager.getInstance().removeAllCookies(null) }
        runCatching { WebView.clearClientCertPreferences(null) }
        runCatching { binding.webView.clearCache(true) }
    }

    private fun isPageReady(): Boolean = pageLoaded && !binding.webView.url.isNullOrBlank()

    private fun currentFragment(): String? {
        val url = binding.webView.url ?: return null
        val index = url.indexOf('#')
        return if (index >= 0 && index < url.length - 1) url.substring(index) else null
    }

    private fun handleBack() {
        if (overlays.mode != MainOverlayController.Mode.NONE) {
            moveTaskToBack(true)
            return
        }
        binding.webView.evaluateJavascript(BACK_SCRIPT) { result ->
            val overlayOpen = result?.trim()?.trim('"') == "1"
            if (overlayOpen) return@evaluateJavascript
            if (binding.webView.canGoBack()) binding.webView.goBack() else moveTaskToBack(true)
        }
    }

    override fun onSslError(primaryError: Int) = overlays.ssl(primaryError)

    override fun onClientCertUnavailable(reason: String) = overlays.cert(reason)

    override fun onLoadError(errorCode: Int, description: String) {
        if (errorCode == WebViewClient.ERROR_FAILED_SSL_HANDSHAKE) {
            overlays.cert(description)
        } else {
            overlays.network(description)
        }
    }

    override fun onHttpError(statusCode: Int) {
        when (HttpStatusPolicy.classify(statusCode)) {
            HttpStatusAction.CERT -> overlays.cert("HTTP $statusCode")
            HttpStatusAction.HTTP -> overlays.http(statusCode)
            HttpStatusAction.NONE -> Unit
        }
    }

    override fun onRendererGone() {
        binding.root.post { recreate() }
    }

    override fun onPageStarted(url: String?) {
        pageLoaded = false
        if (overlays.mode == MainOverlayController.Mode.NONE) binding.progress.isVisible = true
    }

    override fun onPageFinished(url: String?) {
        pageLoaded = true
        binding.progress.isVisible = false
        val route = pendingRoute
        val room = pendingRoom
        val iid = pendingInstance
        pendingRoute = null
        pendingRoom = null
        pendingInstance = null
        if (route != null) {
            val script = if (iid != null && RoutePolicy.isValidInstanceId(iid)) {
                RoutePolicy.hotRouteScript(iid, route, room)
            } else {
                RoutePolicy.hotRouteScript(route)
            }
            binding.webView.evaluateJavascript(script, null)
        }
    }

    private fun openSettings() {
        startActivity(Intent(this, SettingsActivity::class.java))
    }

    private fun openWebViewInfo() {
        val webViewPackage = runCatching { WebViewCompat.getCurrentWebViewPackage(this) }.getOrNull()
        if (webViewPackage == null) {
            toast(getString(R.string.webview_info_unavailable))
            return
        }
        try {
            startActivity(
                Intent(
                    Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
                    Uri.parse("package:${webViewPackage.packageName}"),
                )
            )
        } catch (_: Throwable) {
            toast(getString(R.string.webview_info_unavailable))
        }
    }

    private fun currentWebViewVersion(): String? =
        runCatching { WebViewCompat.getCurrentWebViewPackage(this)?.versionName }.getOrNull()

    private fun loadConfigOrNull(): AppConfig? =
        runCatching { AppContainer.configRepository.loadConfig() }.getOrNull()

    private fun toast(text: String) {
        Toast.makeText(this, text, Toast.LENGTH_SHORT).show()
    }

    override fun onStop() {
        CookieManager.getInstance().flush()
        super.onStop()
    }

    override fun onPause() {
        binding.webView.onPause()
        CookieManager.getInstance().flush()
        super.onPause()
    }

    override fun onResume() {
        super.onResume()
        binding.webView.onResume()
        resumeAlertsIfDeliverable()
        applyPendingReloads()
        val config = loadConfigOrNull()
        if (config?.isConfigured == true && binding.webView.url.isNullOrBlank() &&
            overlays.mode == MainOverlayController.Mode.SETUP
        ) {
            loadWebUi(clearCache = false)
        }
    }

    override fun onDestroy() {
        if (::guard.isInitialized) guard.shutdown()
        binding.webView.stopLoading()
        (binding.webView.parent as? ViewGroup)?.removeView(binding.webView)
        binding.webView.destroy()
        super.onDestroy()
    }

    companion object {
        private const val BACK_SCRIPT =
            "(function(){var m=document.querySelector('.modal-root:not([hidden])');" +
                "var s=document.getElementById('sidebar');" +
                "var b=document.getElementById('sidebar-backdrop');" +
                "var seats=document.querySelector('.seats.is-open');" +
                "var open=(m&&m.childElementCount>0)||(s&&s.classList.contains('is-open'))||" +
                "(b&&!b.hidden)||!!seats;" +
                "if(open){document.dispatchEvent(new KeyboardEvent('keydown',{key:'Escape',bubbles:true}));}" +
                "return open?'1':'0';})()"
    }
}

/** 原生覆盖层控制器（由原 MainOverlayController.kt 合并回主文件，保留类名/Mode/Actions 契约）。 */
class MainOverlayController(
    private val activity: AppCompatActivity,
    private val binding: ActivityMainBinding,
    private val actions: Actions,
) {

    enum class Mode { NONE, SETUP, VERSION, SSL, CERT, NETWORK, HTTP }

    interface Actions {
        fun openSettings()
        fun openWebViewInfo()
        fun retry()
    }

    var mode: Mode = Mode.NONE
        private set

    fun setup() = show(
        Mode.SETUP,
        string(R.string.overlay_setup_title),
        string(R.string.overlay_setup_message),
        string(R.string.action_open_settings),
        { actions.openSettings() },
    )

    fun version(version: String?) {
        val message = if (version.isNullOrBlank()) {
            string(R.string.overlay_version_unknown)
        } else {
            activity.getString(R.string.overlay_version_message, version)
        }
        show(
            Mode.VERSION,
            string(R.string.overlay_version_title),
            message,
            string(R.string.action_open_webview_update),
            { actions.openWebViewInfo() },
            string(R.string.action_retry),
            { actions.retry() },
        )
    }

    fun ssl(primaryError: Int) = show(
        Mode.SSL,
        string(R.string.overlay_ssl_title),
        activity.getString(R.string.overlay_ssl_message_code, primaryError),
        string(R.string.action_open_settings),
        { actions.openSettings() },
        string(R.string.action_retry),
        { actions.retry() },
    )

    fun cert(reason: String) {
        val message = if (reason.isBlank()) {
            string(R.string.overlay_cert_message)
        } else {
            string(R.string.overlay_cert_message) + "\n\n" + reason
        }
        show(
            Mode.CERT,
            string(R.string.overlay_cert_title),
            message,
            string(R.string.action_open_settings),
            { actions.openSettings() },
            string(R.string.action_retry),
            { actions.retry() },
        )
    }

    fun network(detail: String) {
        val message = if (detail.isBlank()) {
            string(R.string.overlay_net_message)
        } else {
            string(R.string.overlay_net_message) + "\n\n" + detail
        }
        show(
            Mode.NETWORK,
            string(R.string.overlay_net_title),
            message,
            string(R.string.action_retry),
            { actions.retry() },
            string(R.string.action_open_settings),
            { actions.openSettings() },
        )
    }

    fun http(statusCode: Int) = show(
        Mode.HTTP,
        string(R.string.overlay_http_title),
        activity.getString(R.string.overlay_http_message, statusCode),
        string(R.string.action_retry),
        { actions.retry() },
        string(R.string.action_open_settings),
        { actions.openSettings() },
    )

    fun hide() {
        mode = Mode.NONE
        binding.overlay.isVisible = false
    }

    private fun show(
        newMode: Mode,
        title: String,
        message: String,
        primaryLabel: String,
        primaryAction: () -> Unit,
        secondaryLabel: String? = null,
        secondaryAction: (() -> Unit)? = null,
    ) {
        mode = newMode
        binding.progress.isVisible = false
        binding.overlayTitle.text = title
        binding.overlayMessage.text = message
        binding.overlayPrimary.text = primaryLabel
        binding.overlayPrimary.setOnClickListener { primaryAction() }
        binding.overlaySecondary.isVisible = secondaryLabel != null
        binding.overlaySecondary.text = secondaryLabel.orEmpty()
        binding.overlaySecondary.setOnClickListener { secondaryAction?.invoke() }
        binding.overlay.isVisible = true
    }

    private fun string(res: Int): String = activity.getString(res)
}
