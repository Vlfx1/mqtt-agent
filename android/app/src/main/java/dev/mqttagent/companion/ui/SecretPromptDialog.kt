package dev.mqttagent.companion.ui

import android.view.WindowManager
import androidx.appcompat.app.AlertDialog
import androidx.fragment.app.FragmentActivity
import com.google.android.material.dialog.MaterialAlertDialogBuilder
import dev.mqttagent.companion.R
import dev.mqttagent.companion.databinding.DialogSecretPromptBinding

/**
 * 批 41 T3：口令输入弹窗（.p12 口令）。
 * FLAG_SECURE + 禁 autofill/联想 + 用后清空输入框；不落盘、不日志。
 * 取消（负按钮/返回/点外部）通过 onDismiss 回调 onCancel，供调用方清零内存。
 */
object SecretPromptDialog {

    fun show(
        activity: FragmentActivity,
        title: String,
        onConfirm: (CharArray) -> Unit,
        onCancel: () -> Unit = {},
    ) {
        val binding = DialogSecretPromptBinding.inflate(activity.layoutInflater)
        val dialog = MaterialAlertDialogBuilder(activity)
            .setTitle(title)
            .setView(binding.root)
            .setNegativeButton(R.string.action_cancel, null)
            .setPositiveButton(R.string.action_confirm, null)
            .create()
        var confirmed = false
        dialog.setOnShowListener {
            dialog.window?.setFlags(
                WindowManager.LayoutParams.FLAG_SECURE,
                WindowManager.LayoutParams.FLAG_SECURE,
            )
            dialog.getButton(AlertDialog.BUTTON_POSITIVE).setOnClickListener {
                val value = binding.secretInput.text?.toString().orEmpty()
                binding.secretInput.text?.clear()
                confirmed = true
                onConfirm(value.toCharArray())
                dialog.dismiss()
            }
        }
        dialog.setOnDismissListener {
            binding.secretInput.text?.clear()
            if (!confirmed) onCancel()
        }
        dialog.show()
    }
}
