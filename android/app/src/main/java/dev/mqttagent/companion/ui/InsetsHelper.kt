package dev.mqttagent.companion.ui

import android.view.View
import androidx.core.view.ViewCompat
import androidx.core.view.WindowInsetsCompat

/**
 * 批 41 T3：Edge-to-Edge 原生避让。
 * 把 systemBars + displayCutout + ime 的 insets 直接加到根容器 padding；
 * 不依赖 WebUI CSS env(safe-area-inset-*)（WebView 对系统栏取值不可靠）。
 */
object InsetsHelper {
    fun apply(root: View) {
        ViewCompat.setOnApplyWindowInsetsListener(root) { view, insets ->
            val bars = insets.getInsets(
                WindowInsetsCompat.Type.systemBars() or
                    WindowInsetsCompat.Type.displayCutout() or
                    WindowInsetsCompat.Type.ime()
            )
            view.setPadding(bars.left, bars.top, bars.right, bars.bottom)
            insets
        }
        ViewCompat.requestApplyInsets(root)
    }
}
