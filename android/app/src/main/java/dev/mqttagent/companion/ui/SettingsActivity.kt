package dev.mqttagent.companion.ui

import android.os.Build
import android.os.Bundle
import android.view.View
import android.view.WindowManager
import android.widget.AdapterView
import android.widget.ArrayAdapter
import android.widget.Toast
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.core.view.isVisible
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.lifecycleScope
import androidx.lifecycle.repeatOnLifecycle
import dev.mqttagent.companion.BuildConfig
import dev.mqttagent.companion.R
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.ConnPhase
import dev.mqttagent.companion.core.ConnectionStatus
import dev.mqttagent.companion.core.TestConnCode
import dev.mqttagent.companion.core.TestConnResult
import dev.mqttagent.companion.databinding.ActivitySettingsBinding
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

/**
 * 批 41 T3：设置/保活自检页（FLAG_SECURE）。
 * 连接状态、服务启停、测试连接、本地测试通知、配置表单、JSON 导入、
 * .p12 证书管理与 GKD 四件套卡片。
 */
class SettingsActivity : AppCompatActivity() {

    private lateinit var binding: ActivitySettingsBinding
    private lateinit var form: SettingsConfigForm
    private lateinit var certController: SettingsCertController
    private lateinit var keepAliveCards: SettingsKeepAliveCards

    private val notificationPermission =
        registerForActivityResult(ActivityResultContracts.RequestPermission()) { granted ->
            toast(getString(if (granted) R.string.granted else R.string.denied))
            keepAliveCards.render()
        }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.setFlags(WindowManager.LayoutParams.FLAG_SECURE, WindowManager.LayoutParams.FLAG_SECURE)
        enableEdgeToEdge()
        binding = ActivitySettingsBinding.inflate(layoutInflater)
        setContentView(binding.root)
        InsetsHelper.apply(binding.root)
        form = SettingsConfigForm(binding) { saved -> onConfigSaved(saved) }
        certController = SettingsCertController(this, binding)
        keepAliveCards = SettingsKeepAliveCards(
            this,
            binding.keepAliveContainer,
            object : SettingsKeepAliveCards.Callbacks {
                override fun onToggleService() = toggleService()
                override fun onToggleAutoStart(value: Boolean) = saveFlag {
                    copy(autoStartOnBoot = value)
                }
                override fun onToggleExcludeRecents(value: Boolean) {
                    saveFlag { copy(excludeFromRecents = value) }
                    runCatching {
                        AppContainer.serviceBridge.applyExcludeFromRecents(applicationContext, value)
                    }
                }
                override fun onRequestNotificationPermission() = requestNotificationPermission()
            },
        )
        binding.backButton.setOnClickListener { finish() }
        binding.refreshStatusButton.setOnClickListener { refreshStatuses() }
        binding.saveButton.setOnClickListener { form.save() }
        binding.importJsonButton.setOnClickListener { showJsonImport() }
        binding.testConnectionButton.setOnClickListener { testConnection() }
        binding.localNotificationButton.setOnClickListener { sendLocalTestNotification() }
        binding.reloadWebuiButton.setOnClickListener {
            requestWebViewReload()
            toast(getString(R.string.reload_requested))
        }
        binding.serviceToggleButton.setOnClickListener { toggleService() }
        binding.importP12Button.setOnClickListener { certController.launchPicker() }
        binding.deleteP12Button.setOnClickListener { certController.confirmDelete() }
        binding.versionText.text = getString(
            R.string.about_version_format,
            BuildConfig.VERSION_NAME,
            BuildConfig.VERSION_NAME,
        )
        form.load()
        setupInstanceSpinner()
        refreshStatuses()
        observeConnection()
    }

    override fun onResume() {
        super.onResume()
        refreshStatuses()
    }

    fun requestWebViewReload() {
        WebViewReloadSignal.requestReload(clearCache = true)
    }

    fun showCertSuccess(resId: Int) {
        form.setError(null)
        toast(getString(resId))
    }

    fun showCertFailure(detail: String) {
        form.setError(getString(R.string.cert_import_failed, detail))
    }

    fun showCertDeleteFailure(detail: String) {
        form.setError(getString(R.string.cert_delete_failed, detail))
    }

    private fun onConfigSaved(saved: AppConfig) {
        AppStateBus.updateConfigRevision(saved.configRevision)
        refreshStatuses()
        requestWebViewReload()
        restartServiceIfRunning()
        toast(getString(R.string.config_saved))
    }

    private fun saveFlag(transform: AppConfig.() -> AppConfig) {
        val config = runCatching { AppContainer.configRepository.loadConfig() }.getOrNull() ?: return
        val saved = runCatching { AppContainer.configRepository.saveConfig(config.transform()) }
            .getOrNull() ?: return
        AppStateBus.updateConfigRevision(saved.configRevision)
        keepAliveCards.render()
    }

    private fun toggleService() {
        val running = runCatching { AppContainer.serviceBridge.isServiceRunning() }.getOrDefault(false)
        if (running) {
            runCatching { AppContainer.serviceBridge.stopService(this) }
            toast(getString(R.string.service_stopped_toast))
        } else {
            AppContainer.serviceBridge.startService(this)
                .onSuccess { toast(getString(R.string.service_started)) }
                .onFailure {
                    form.setError(
                        getString(
                            R.string.service_start_failed,
                            it.message?.takeIf { message -> message.isNotBlank() }
                                ?: getString(R.string.test_error),
                        )
                    )
                }
        }
        refreshStatuses()
    }

    private fun restartServiceIfRunning() {
        if (runCatching { AppContainer.serviceBridge.isServiceRunning() }.getOrDefault(false)) {
            runCatching { AppContainer.serviceBridge.restartService(this) }
        }
    }

    private fun testConnection() {
        val config = form.buildConfig() ?: return
        val password = form.passwordForTest()
        binding.testConnectionButton.isEnabled = false
        binding.actionResult.text = ""
        lifecycleScope.launch {
            val result = withContext(Dispatchers.IO) {
                try {
                    AppContainer.connectionTester.testConnection(config, password)
                } catch (t: Throwable) {
                    TestConnResult(false, TestConnCode.ERROR, t.message ?: "")
                } finally {
                    password?.fill('\u0000')
                }
            }
            binding.testConnectionButton.isEnabled = true
            binding.actionResult.text = describe(result)
        }
    }

    private fun sendLocalTestNotification() {
        val ok = runCatching {
            AppContainer.notificationDispatcher.showLocalTestAlert(this)
        }.getOrDefault(false)
        toast(getString(if (ok) R.string.notification_sent else R.string.notification_failed))
    }

    private fun showJsonImport() {
        JsonImportDialog().also { dialog ->
            dialog.onImported = {
                form.load()
                setupInstanceSpinner()
                refreshStatuses()
                requestWebViewReload()
                restartServiceIfRunning()
            }
            dialog.show(supportFragmentManager, "json-import")
        }
    }

    private fun refreshStatuses() {
        certController.refreshMeta()
        keepAliveCards.render()
        val running = runCatching { AppContainer.serviceBridge.isServiceRunning() }.getOrDefault(false)
        binding.serviceToggleButton.text = getString(
            if (running) R.string.action_stop_service else R.string.action_start_service
        )
        updateStatus(AppStateBus.connectionStatus.value)
    }

    private fun observeConnection() {
        lifecycleScope.launch {
            repeatOnLifecycle(Lifecycle.State.STARTED) {
                AppStateBus.connectionStatus.collect { updateStatus(it) }
            }
        }
    }

    private fun updateStatus(status: ConnectionStatus) {
        val label = when (status.phase) {
            ConnPhase.UNCONFIGURED -> R.string.status_unconfigured
            ConnPhase.STOPPED -> R.string.status_stopped
            ConnPhase.CONNECTING -> R.string.status_connecting
            ConnPhase.CONNECTED -> R.string.status_connected
            ConnPhase.RECONNECTING -> R.string.status_reconnecting
            ConnPhase.AUTH_ERROR -> R.string.status_auth_error
            ConnPhase.TLS_ERROR -> R.string.status_tls_error
            ConnPhase.NET_ERROR -> R.string.status_net_error
            ConnPhase.ERROR -> R.string.status_error
        }
        val color = when (status.phase) {
            ConnPhase.CONNECTED -> R.color.status_ok
            ConnPhase.CONNECTING, ConnPhase.RECONNECTING -> R.color.status_warn
            ConnPhase.AUTH_ERROR, ConnPhase.TLS_ERROR, ConnPhase.NET_ERROR, ConnPhase.ERROR ->
                R.color.status_error
            ConnPhase.UNCONFIGURED, ConnPhase.STOPPED -> R.color.status_idle
        }
        binding.statusBadge.text = getString(label)
        binding.statusBadge.setTextColor(ContextCompat.getColor(this, color))
        binding.statusDetail.isVisible = status.detail.isNotBlank()
        binding.statusDetail.text = status.detail
    }

    private fun describe(result: TestConnResult): String {
        val label = when (result.code) {
            TestConnCode.OK -> R.string.test_ok
            TestConnCode.INVALID_CONFIG -> R.string.test_invalid_config
            TestConnCode.NET_UNREACHABLE -> R.string.test_net_unreachable
            TestConnCode.SERVER_TLS_ERROR -> R.string.test_server_tls
            TestConnCode.CLIENT_CERT_ERROR -> R.string.test_client_cert
            TestConnCode.AUTH_REJECTED -> R.string.test_auth_rejected
            TestConnCode.ERROR -> R.string.test_error
        }
        return if (result.detail.isBlank()) {
            getString(R.string.test_result_format, getString(label))
        } else {
            getString(
                R.string.test_result_format,
                getString(R.string.test_detail_format, getString(label), result.detail),
            )
        }
    }

    private var updatingInstanceSpinner = false
    private var instanceIdsForSpinner: List<String> = emptyList()

    private fun setupInstanceSpinner() {
        val config = runCatching { AppContainer.configRepository.loadConfig() }.getOrNull() ?: return
        val profiles = config.instances.ifEmpty { listOf(config.toInstanceConfig()) }
        instanceIdsForSpinner = profiles.map { it.instanceId }
        val labels = profiles.map { p ->
            if (p.instanceLabel.isBlank()) p.instanceId else "${p.instanceId}（${p.instanceLabel}）"
        }
        updatingInstanceSpinner = true
        binding.activeInstanceSpinner.adapter = ArrayAdapter(
            this, android.R.layout.simple_spinner_item, labels,
        ).apply { setDropDownViewResource(android.R.layout.simple_spinner_dropdown_item) }
        val currentId = config.activeInstanceId.ifBlank { config.instanceId }.ifBlank { "local" }
        val idx = instanceIdsForSpinner.indexOf(currentId).takeIf { it >= 0 } ?: 0
        if (instanceIdsForSpinner.isNotEmpty()) binding.activeInstanceSpinner.setSelection(idx, false)
        updatingInstanceSpinner = false
        binding.activeInstanceSpinner.onItemSelectedListener =
            object : AdapterView.OnItemSelectedListener {
                override fun onItemSelected(
                    parent: AdapterView<*>?,
                    view: View?,
                    position: Int,
                    id: Long,
                ) {
                    if (updatingInstanceSpinner) return
                    val selected = instanceIdsForSpinner.getOrNull(position) ?: return
                    val cur = runCatching { AppContainer.configRepository.getActiveInstanceId() }
                        .getOrDefault("local")
                    if (selected == cur) return
                    val switched = runCatching {
                        AppContainer.configRepository.setActiveInstanceId(selected)
                    }.getOrNull()
                    if (switched != null) {
                        // 轻量热切换多实例引擎活跃实例（不断开其它实例子连接）
                        AppContainer.mqttEngine.setActiveInstance(selected)
                    }
                    form.load()
                    refreshStatuses()
                    runCatching { certController.refreshMeta() }
                    WebViewReloadSignal.requestReload(clearCache = true)
                }

                override fun onNothingSelected(parent: AdapterView<*>?) = Unit
            }
    }

    private fun requestNotificationPermission() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            notificationPermission.launch(android.Manifest.permission.POST_NOTIFICATIONS)
        } else {
            runCatching { AppContainer.serviceBridge.openNotificationSettings(this) }
        }
    }

    private fun toast(text: String) {
        Toast.makeText(this, text, Toast.LENGTH_SHORT).show()
    }
}
