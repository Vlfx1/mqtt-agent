package dev.mqttagent.companion.ui

import android.app.Dialog
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.content.DialogInterface
import android.os.Build
import android.os.Bundle
import android.view.WindowManager
import android.widget.Toast
import androidx.appcompat.app.AlertDialog
import androidx.core.view.isVisible
import androidx.fragment.app.DialogFragment
import androidx.lifecycle.lifecycleScope
import com.google.android.material.dialog.MaterialAlertDialogBuilder
import dev.mqttagent.companion.R
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.databinding.DialogJsonImportBinding
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

/**
 * 批 41 T3：D-3=A 的「粘贴 JSON 一键导入」弹窗。
 * FLAG_SECURE、禁 autofill/联想；整单交给 ConfigRepository.importJsonConfig 原子校验；
 * 解析/加密落盘在 Dispatchers.IO 执行；成功后清空输入框与剪贴板，原文不落盘。
 */
class JsonImportDialog : DialogFragment() {

    var onImported: ((AppConfig) -> Unit)? = null

    private var dialogBinding: DialogJsonImportBinding? = null

    override fun onCreateDialog(savedInstanceState: Bundle?): Dialog {
        val binding = DialogJsonImportBinding.inflate(layoutInflater)
        dialogBinding = binding
        val dialog = MaterialAlertDialogBuilder(requireContext())
            .setTitle(R.string.dialog_json_title)
            .setView(binding.root)
            .setNegativeButton(R.string.action_cancel, null)
            .setPositiveButton(R.string.action_import, null)
            .create()
        dialog.setOnShowListener {
            dialog.window?.setFlags(
                WindowManager.LayoutParams.FLAG_SECURE,
                WindowManager.LayoutParams.FLAG_SECURE,
            )
            dialog.getButton(AlertDialog.BUTTON_POSITIVE).setOnClickListener {
                val raw = binding.jsonInput.text?.toString()?.trim().orEmpty()
                if (raw.isEmpty()) {
                    showError(binding, getString(R.string.json_empty))
                    return@setOnClickListener
                }
                val positive = dialog.getButton(AlertDialog.BUTTON_POSITIVE)
                positive.isEnabled = false
                lifecycleScope.launch {
                    val imported = withContext(Dispatchers.IO) {
                        try {
                            AppContainer.configRepository.importJsonConfig(raw)
                        } catch (t: Throwable) {
                            Result.failure<AppConfig>(t)
                        }
                    }
                    positive.isEnabled = true
                    imported.onSuccess { config ->
                        binding.jsonInput.text?.clear()
                        clearClipboard()
                        AppStateBus.updateConfigRevision(config.configRevision)
                        onImported?.invoke(config)
                        Toast.makeText(requireContext(), R.string.json_success, Toast.LENGTH_SHORT).show()
                        dismiss()
                    }.onFailure { error ->
                        val detail = error.message?.takeIf { it.isNotBlank() }
                            ?: getString(R.string.test_error)
                        showError(binding, getString(R.string.config_import_failed, detail))
                    }
                }
            }
        }
        return dialog
    }

    override fun onDismiss(dialog: DialogInterface) {
        dialogBinding?.jsonInput?.text?.clear()
        dialogBinding = null
        super.onDismiss(dialog)
    }

    override fun onStart() {
        super.onStart()
        dialog?.window?.setFlags(
            WindowManager.LayoutParams.FLAG_SECURE,
            WindowManager.LayoutParams.FLAG_SECURE,
        )
    }

    private fun showError(binding: DialogJsonImportBinding, message: String) {
        binding.jsonError.isVisible = true
        binding.jsonError.text = message
    }

    private fun clearClipboard() {
        val manager = requireContext()
            .getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager ?: return
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
            manager.clearPrimaryClip()
        } else {
            manager.setPrimaryClip(ClipData.newPlainText("", ""))
        }
    }
}
