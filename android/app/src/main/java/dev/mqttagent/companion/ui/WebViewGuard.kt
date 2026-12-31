package dev.mqttagent.companion.ui

import android.content.Context
import android.content.Intent
import android.graphics.Bitmap
import android.net.Uri
import android.net.http.SslError
import android.webkit.ClientCertRequest
import android.webkit.RenderProcessGoneDetail
import android.webkit.SslErrorHandler
import android.webkit.WebResourceError
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebView
import android.webkit.WebViewClient
import dev.mqttagent.companion.core.ClientCertMaterial
import java.io.ByteArrayInputStream
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException

/**
 * 批 41 T3：443 mTLS WebView 守卫。
 *
 * - 客户端证书只向配置的 serverOrigin（https，host:port 归一）出示；
 * - 取证（Keystore 解密）在后台线程，proceed/cancel 一律 view.post 回 UI；
 * - onReceivedSslError 永远 cancel，绝不 proceed；
 * - 同源 HTTPS 之外一律不加载（外域 https 交外部浏览器，http/其它静默拒绝）。
 */
class WebViewGuard(
    private val appContext: Context,
    private val originProvider: () -> String?,
    private val certProvider: () -> ClientCertMaterial?,
    private val listener: Listener,
) : WebViewClient() {

    interface Listener {
        fun onSslError(primaryError: Int)
        fun onClientCertUnavailable(reason: String)
        fun onLoadError(errorCode: Int, description: String)
        fun onHttpError(statusCode: Int)
        fun onRendererGone()
        fun onPageStarted(url: String?)
        fun onPageFinished(url: String?)
    }

    private val certExecutor = Executors.newSingleThreadExecutor { runnable ->
        Thread(runnable, "b41-webview-cert").apply { isDaemon = true }
    }

    @Volatile
    private var closed = false

    private fun configuredOrigin(): NormalizedOrigin? = OriginPolicy.parseServerOrigin(originProvider())

    private fun sameOrigin(url: String?): Boolean =
        OriginPolicy.isSameOrigin(configuredOrigin(), OriginPolicy.parseUrl(url))

    override fun onReceivedClientCertRequest(view: WebView, request: ClientCertRequest) {
        val host = request.host
        val port = request.port
        val keyTypes = request.keyTypes
        if (closed) {
            view.post { request.cancel() }
            return
        }
        try {
            certExecutor.execute {
                val origin = configuredOrigin()
                val same = OriginPolicy.matchesHostPort(origin, host, port)
                val material = if (same) runCatching { certProvider() }.getOrNull() else null
                val keyAccepted = material != null && KeyTypePolicy.accepts(keyTypes, material.metadata.keyAlgorithm)
                view.post {
                    if (closed) {
                        request.cancel()
                        return@post
                    }
                    when {
                        origin == null || !same -> {
                            request.cancel()
                            listener.onClientCertUnavailable("非同源证书请求已拒绝")
                        }
                        material == null -> {
                            request.cancel()
                            listener.onClientCertUnavailable("未导入客户端证书")
                        }
                        !keyAccepted -> {
                            request.cancel()
                            listener.onClientCertUnavailable("证书密钥类型不被服务器接受")
                        }
                        else -> try {
                            request.proceed(material.privateKey, material.certificateChain)
                        } catch (_: Throwable) {
                            request.cancel()
                            listener.onClientCertUnavailable("客户端证书使用失败")
                        }
                    }
                }
            }
        } catch (_: RejectedExecutionException) {
            view.post { request.cancel() }
        }
    }

    override fun onReceivedSslError(view: WebView, handler: SslErrorHandler, error: SslError) {
        handler.cancel()
        listener.onSslError(error.primaryError)
    }

    override fun shouldOverrideUrlLoading(view: WebView, request: WebResourceRequest): Boolean {
        val url = request.url?.toString() ?: return true
        if (sameOrigin(url)) return false
        val candidate = OriginPolicy.parseUrl(url) ?: return true
        if (candidate.scheme == "https") openExternal(url)
        return true
    }

    override fun shouldInterceptRequest(view: WebView, request: WebResourceRequest): WebResourceResponse? {
        val url = request.url?.toString() ?: return null
        val candidate = OriginPolicy.parseUrl(url) ?: return null
        if (candidate.scheme != "https" && candidate.scheme != "http") return null
        if (sameOrigin(url)) return null
        return WebResourceResponse(
            "text/plain",
            "utf-8",
            403,
            "Blocked",
            mapOf("Cache-Control" to "no-store"),
            ByteArrayInputStream(ByteArray(0)),
        )
    }

    override fun onReceivedError(view: WebView, request: WebResourceRequest, error: WebResourceError) {
        if (!request.isForMainFrame) return
        listener.onLoadError(error.errorCode, error.description?.toString().orEmpty())
    }

    override fun onReceivedHttpError(view: WebView, request: WebResourceRequest, errorResponse: WebResourceResponse) {
        if (request.isForMainFrame) listener.onHttpError(errorResponse.statusCode)
    }

    override fun onRenderProcessGone(view: WebView, detail: RenderProcessGoneDetail): Boolean {
        listener.onRendererGone()
        return true
    }

    override fun onPageStarted(view: WebView, url: String?, favicon: Bitmap?) {
        listener.onPageStarted(url)
    }

    override fun onPageFinished(view: WebView, url: String?) {
        listener.onPageFinished(url)
    }

    fun shutdown() {
        closed = true
        certExecutor.shutdownNow()
    }

    private fun openExternal(url: String) {
        try {
            val intent = Intent(Intent.ACTION_VIEW, Uri.parse(url))
                .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            appContext.startActivity(intent)
        } catch (_: Throwable) {
            // 无浏览器/无权限：静默拒绝，绝不在 WebView 内加载外域。
        }
    }
}
