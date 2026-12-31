package dev.mqttagent.companion.ui

import android.net.Uri
import android.webkit.CookieManager
import android.webkit.WebView
import androidx.activity.result.ActivityResultLauncher
import androidx.activity.result.contract.ActivityResultContracts
import androidx.lifecycle.lifecycleScope
import com.google.android.material.dialog.MaterialAlertDialogBuilder
import dev.mqttagent.companion.R
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.core.CertMetadata
import dev.mqttagent.companion.databinding.ActivitySettingsBinding
import dev.mqttagent.companion.security.CertExpiry
import dev.mqttagent.companion.security.CertValidity
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

/**
 * 批 41 T3：.p12 证书管理。
 * SAF 读取上限 1 MiB → 口令弹窗 → T1 importPkcs12（fail-closed 不覆写）→
 * clearClientCertPreferences → 清 Cookie → 信号 MainActivity 清缓存/reload → 重启保活服务。
 */
class SettingsCertController(
    private val activity: SettingsActivity,
    private val binding: ActivitySettingsBinding,
) {
    private val maxBytes = 1024 * 1024

    private val picker: ActivityResultLauncher<Array<String>> =
        activity.registerForActivityResult(ActivityResultContracts.OpenDocument()) { uri ->
            if (uri != null) readAndPrompt(uri)
        }

    fun launchPicker() = picker.launch(arrayOf("*/*"))

    fun refreshMeta() {
        val metadata = runCatching { scopedRepo().loadCertMetadata() }.getOrNull()
        binding.certMeta.text = if (metadata == null) {
            activity.getString(R.string.cert_none)
        } else {
            format(metadata)
        }
        binding.deleteP12Button.isEnabled = metadata != null
    }

    fun confirmDelete() {
        MaterialAlertDialogBuilder(activity)
            .setTitle(R.string.cert_delete_title)
            .setMessage(R.string.cert_delete_message)
            .setNegativeButton(R.string.action_cancel, null)
            .setPositiveButton(R.string.action_confirm) { _, _ ->
                val failure = try {
                    scopedRepo().clearClientCert()
                    val remaining = scopedRepo().loadCertMetadata()
                    if (remaining != null) IllegalStateException("证书仍存在") else null
                } catch (t: Throwable) {
                    t
                }
                refreshMeta()
                if (failure != null) {
                    val detail = failure.message?.takeIf { it.isNotBlank() }
                        ?: activity.getString(R.string.test_error)
                    activity.showCertDeleteFailure(detail)
                } else {
                    activity.showCertSuccess(R.string.cert_deleted)
                    clearTrustAndReload()
                }
            }
            .show()
    }

    private fun readAndPrompt(uri: Uri) {
        activity.lifecycleScope.launch {
            val bytes = withContext(Dispatchers.IO) {
                try {
                    activity.contentResolver.openInputStream(uri)?.use { readLimited(it) }
                } catch (_: Throwable) {
                    null
                }
            }
            if (bytes == null || bytes.isEmpty()) {
                bytes?.fill(0)
                activity.showCertFailure(activity.getString(R.string.cert_read_failed))
                return@launch
            }
            if (bytes.size > maxBytes) {
                bytes.fill(0)
                activity.showCertFailure(activity.getString(R.string.cert_too_large))
                return@launch
            }
            var importStarted = false
            SecretPromptDialog.show(
                activity,
                activity.getString(R.string.cert_password_title),
                onConfirm = { password ->
                    importStarted = true
                    activity.lifecycleScope.launch {
                        val result = withContext(Dispatchers.IO) {
                            try {
                                scopedRepo().importPkcs12(bytes, password)
                            } catch (t: Throwable) {
                                Result.failure<CertMetadata>(t)
                            } finally {
                                password.fill('\u0000')
                                bytes.fill(0)
                            }
                        }
                        result.onSuccess {
                            refreshMeta()
                            activity.showCertSuccess(R.string.cert_import_success)
                            clearTrustAndReload()
                        }.onFailure { error ->
                            val detail = error.message?.takeIf { it.isNotBlank() }
                                ?: activity.getString(R.string.test_error)
                            activity.showCertFailure(detail)
                        }
                    }
                },
                onCancel = {
                    if (!importStarted) bytes.fill(0)
                },
            )
        }
    }

    /**
     * 格式化证书元信息与有效期状态。
     *
     * @param nowMs 当前时间（epoch 毫秒）；缺省取系统时钟，供单测注入固定时刻。
     */
    private fun format(metadata: CertMetadata, nowMs: Long = System.currentTimeMillis()): String {
        val formatter = SimpleDateFormat("yyyy-MM-dd HH:mm", Locale.US)
        val statusRes = when (CertExpiry.status(metadata.notAfterEpochMs, nowMs)) {
            CertValidity.EXPIRED -> R.string.cert_status_expired
            CertValidity.EXPIRING_SOON -> R.string.cert_status_expiring
            CertValidity.VALID -> R.string.cert_status_valid
        }
        val base = activity.getString(
            R.string.cert_meta_format,
            metadata.subject,
            metadata.issuer,
            formatter.format(Date(metadata.notBeforeEpochMs)),
            formatter.format(Date(metadata.notAfterEpochMs)),
            metadata.sha256Fingerprint,
            metadata.keyAlgorithm,
        )
        return base + "\n" + activity.getString(statusRes)
    }

    private fun clearTrustAndReload() {
        try {
            WebView.clearClientCertPreferences { clearCookiesAndReload() }
        } catch (_: Throwable) {
            clearCookiesAndReload()
        }
    }

    /**
     * P2-2：即使 clearClientCertPreferences 抛异常，也必须清 Cookie 再 reload。
     */
    private fun clearCookiesAndReload() {
        try {
            CookieManager.getInstance().removeAllCookies {
                CookieManager.getInstance().flush()
                finishReload()
            }
        } catch (_: Throwable) {
            runCatching { CookieManager.getInstance().flush() }
            finishReload()
        }
    }

    private fun finishReload() {
        activity.runOnUiThread {
            activity.requestWebViewReload()
            runCatching { AppContainer.serviceBridge.restartService(activity) }
        }
    }

    private fun scopedRepo() = AppContainer.configRepositoryFor(
        runCatching { AppContainer.configRepository.getActiveInstanceId() }.getOrDefault("local"),
    )

    private fun readLimited(input: InputStream): ByteArray {
        val output = ByteArrayOutputStream()
        val buffer = ByteArray(8192)
        var total = 0
        while (true) {
            val read = input.read(buffer)
            if (read < 0) break
            if (total + read > maxBytes + 1) {
                output.write(buffer, 0, maxBytes + 1 - total)
                break
            }
            output.write(buffer, 0, read)
            total += read
            if (total > maxBytes) break
        }
        return output.toByteArray()
    }
}
