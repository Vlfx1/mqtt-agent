package dev.mqttagent.companion.ui

import androidx.core.view.isVisible
import com.google.android.material.textfield.TextInputEditText
import dev.mqttagent.companion.R
import dev.mqttagent.companion.core.AppConfig
import dev.mqttagent.companion.core.AppContainer
import dev.mqttagent.companion.core.AppStateBus
import dev.mqttagent.companion.core.ConfigRepository
import dev.mqttagent.companion.databinding.ActivitySettingsBinding
import dev.mqttagent.companion.security.ConfigValidation

/**
 * 批 41 T3：连接配置表单。
 * serverOrigin 走纯逻辑 OriginPolicy 先校验，再交给 ConfigRepository 归一；
 * Broker 密码 saveEnabled=false、不回显、用后清零；保存是整单校验后的原子动作。
 */
class SettingsConfigForm(
    private val binding: ActivitySettingsBinding,
    private val onSaved: (AppConfig) -> Unit,
) {
    private val formStore get() = SettingsInstanceFormStore(AppContainer.configRepository)

    /** 所有读写统一经当前活动实例 scoped 仓库（save/load/has/passwordForTest/ensureClientId 同槽）。 */
    private val repo: ConfigRepository get() = formStore.activeScopedRepo()

    fun load() {
        val config = runCatching { repo.loadConfig() }.getOrDefault(AppConfig())
        binding.originInput.setText(config.serverOrigin)
        binding.basePathInput.setText(config.webuiBasePath)
        binding.wsPathInput.setText(config.mqttWsPath)
        binding.usernameInput.setText(config.mqttUsername)
        binding.namespaceInput.setText(config.listenNamespace)
        binding.agentInput.setText(config.listenAgentId)
        binding.passwordInput.setText("")
        binding.passwordLayout.hint = contextString(
            if (runCatching { repo.hasMqttPassword() }.getOrDefault(false)) {
                R.string.password_saved_hint
            } else {
                R.string.hint_password
            }
        )
        binding.watchGroupsSwitch.isChecked = config.watchGroups
        binding.watchMentionAllSwitch.isChecked = config.watchMentionAll
        binding.dualSubscribeSwitch.isChecked = config.dualSubscribeLegacyV1
        setError(null)
    }

    fun save() {
        val config = buildConfig() ?: return
        val typedPassword = passwordText()
        // P2-1：先落新密码（失败即返回，不写 config），再整单 saveConfig。
        if (typedPassword.isNotEmpty()) {
            val chars = typedPassword.toCharArray()
            try {
                repo.saveMqttPassword(chars)
            } catch (t: Throwable) {
                setError(t.message ?: contextString(R.string.error_generic))
                return
            } finally {
                chars.fill('\u0000')
            }
        }
        val saved = runCatching { repo.saveConfig(config) }.getOrElse {
            setError(it.message ?: contextString(R.string.error_generic))
            return
        }
        runCatching { repo.ensureClientId() }
        AppStateBus.updateConfigRevision(saved.configRevision)
        binding.passwordInput.setText("")
        binding.passwordLayout.hint = contextString(R.string.password_saved_hint)
        setError(null)
        onSaved(saved)
    }

    fun buildConfig(): AppConfig? {
        setError(null)
        val originRaw = text(binding.originInput)
        if (OriginPolicy.parseServerOrigin(originRaw) == null) return fail(R.string.error_origin)
        val normalizedResult = repo.normalizeOrigin(originRaw)
        val normalized = normalizedResult.getOrNull()
            ?: return failMessage(normalizedResult.exceptionOrNull()?.message)
        val canonical = OriginPolicy.parseServerOrigin(normalized)
            ?.let { OriginPolicy.format(it) }
            ?: return fail(R.string.error_origin)
        val username = text(binding.usernameInput)
        if (username.isEmpty()) return fail(R.string.error_username)
        val usernameResult = ConfigValidation.username(username)
        if (usernameResult.isFailure) return failMessage(usernameResult.exceptionOrNull()?.message)
        val namespace = text(binding.namespaceInput)
        if (!RoutePolicy.isValidNamespace(namespace)) return fail(R.string.error_namespace)
        val namespaceResult = repo.validateNamespace(namespace)
        if (namespaceResult.isFailure) return failMessage(namespaceResult.exceptionOrNull()?.message)
        val agentId = text(binding.agentInput)
        if (!RoutePolicy.isValidAgentId(agentId)) return fail(R.string.error_agent)
        val agentResult = repo.validateAgentId(agentId)
        if (agentResult.isFailure) return failMessage(agentResult.exceptionOrNull()?.message)
        val typedPassword = passwordText()
        if (typedPassword.isEmpty() && !runCatching { repo.hasMqttPassword() }.getOrDefault(false)) {
            return fail(R.string.error_password)
        }
        val base = runCatching { repo.loadConfig() }.getOrDefault(AppConfig())
        return base.copy(
            serverOrigin = canonical,
            webuiBasePath = AppConfig.normalizeWebPath(
                text(binding.basePathInput),
                ensureTrailingSlash = true,
            ),
            mqttWsPath = AppConfig.normalizeWebPath(
                text(binding.wsPathInput),
                ensureTrailingSlash = false,
            ),
            mqttUsername = username,
            listenNamespace = namespace,
            listenAgentId = agentId,
            watchGroups = binding.watchGroupsSwitch.isChecked,
            watchMentionAll = binding.watchMentionAllSwitch.isChecked,
            dualSubscribeLegacyV1 = binding.dualSubscribeSwitch.isChecked,
        )
    }

    fun passwordForTest(): CharArray? {
        val typed = passwordText()
        if (typed.isNotEmpty()) return typed.toCharArray()
        return runCatching { repo.getMqttPassword() }.getOrNull()
    }

    fun setError(message: String?) {
        binding.formError.isVisible = message != null
        binding.formError.text = message.orEmpty()
    }

    private fun fail(res: Int): AppConfig? = failMessage(contextString(res))

    private fun failMessage(message: String?): AppConfig? {
        setError(message ?: contextString(R.string.error_generic))
        return null
    }

    private fun text(input: TextInputEditText): String = input.text?.toString()?.trim().orEmpty()

    private fun passwordText(): String = binding.passwordInput.text?.toString().orEmpty()

    private fun contextString(res: Int): String = binding.root.context.getString(res)
}

/** 设置表单活动实例仓库解析（纯 JVM 无 Android View 依赖，供表单与回归单测共用同一槽位解析逻辑）。 */
internal class SettingsInstanceFormStore(
    private val rootRepo: ConfigRepository,
    private val scopedResolver: ((String) -> ConfigRepository)? = null,
) {
    fun activeInstanceId(): String {
        val cfg = rootRepo.loadConfig()
        return cfg.activeInstanceId.ifBlank { cfg.instanceId }.ifBlank { "local" }
    }

    fun activeScopedRepo(): ConfigRepository {
        val resolver = scopedResolver
        return if (resolver != null) resolver(activeInstanceId()) else rootRepo.forInstance(activeInstanceId())
    }

    /** 与表单 save() 一致的槽位写入序列：先落密码再整单 saveConfig，最后 ensureClientId（返回落盘配置）。 */
    fun saveToActiveSlot(config: AppConfig, passwordChars: CharArray?): AppConfig {
        val repo = activeScopedRepo()
        val id = activeInstanceId()
        if (passwordChars != null && passwordChars.isNotEmpty()) {
            repo.saveMqttPassword(passwordChars.copyOf())
        }
        val saved = repo.saveConfig(config.copy(instanceId = id, activeInstanceId = id))
        repo.ensureClientId()
        return saved
    }

    fun loadFromActiveSlot(): AppConfig = activeScopedRepo().loadConfig()
    fun hasPasswordInActiveSlot(): Boolean = activeScopedRepo().hasMqttPassword()
    fun passwordForActiveTest(): CharArray? = activeScopedRepo().getMqttPassword()?.copyOf()
    fun ensureClientIdForActive(): String = activeScopedRepo().ensureClientId()
}
