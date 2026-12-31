package dev.mqttagent.companion.mqtt

import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.ConnPhase
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions
import org.eclipse.paho.mqttv5.common.MqttException
import org.eclipse.paho.mqttv5.common.MqttSecurityException
import java.net.ConnectException
import java.net.SocketException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.security.cert.CertificateException
import javax.net.SocketFactory
import javax.net.ssl.SSLException

internal object MqttSessionOptions {
    const val SESSION_EXPIRY_SECONDS = 86_400L

    fun build(
        config: AppConfig,
        password: ByteArray,
        socketFactory: SocketFactory?,
    ): MqttConnectionOptions = MqttConnectionOptions().apply {
        setCleanStart(false)
        setSessionExpiryInterval(SESSION_EXPIRY_SECONDS)
        setKeepAliveInterval(60)
        setAutomaticReconnect(false)
        setConnectionTimeout(15)
        setUserName(config.mqttUsername)
        setPassword(password)
        if (socketFactory != null) {
            setSocketFactory(socketFactory)
            setHttpsHostnameVerificationEnabled(true)
        }
    }
}

internal object StatusMapper {
    fun phaseFor(error: Throwable): ConnPhase = when {
        error is MqttSecurityException -> ConnPhase.AUTH_ERROR
        error is MqttException && error.reasonCode in AUTH_CODES -> ConnPhase.AUTH_ERROR
        error is SSLException || error is CertificateException -> ConnPhase.TLS_ERROR
        error is UnknownHostException ||
            error is ConnectException ||
            error is SocketTimeoutException ||
            error is SocketException -> ConnPhase.NET_ERROR
        else -> ConnPhase.ERROR
    }

    fun phaseForDisconnect(code: Int): ConnPhase =
        if (code in AUTH_CODES) ConnPhase.AUTH_ERROR else ConnPhase.RECONNECTING

    private val AUTH_CODES = setOf(4, 5, 134, 135)
}

internal object ClientIdPolicy {
    private val PATTERN = Regex("^android-notify-[0-9a-f]{8}$")

    fun resolve(raw: String, ensure: () -> String): String =
        if (PATTERN.matches(raw)) raw else ensure()
}
