package dev.mqttagent.companion.mqtt

import android.content.Context

internal interface DedupePersistence {
    fun load(): List<String>
    fun save(ids: List<String>): Boolean
}

internal class SharedPrefsDedupePersistence(context: Context) : DedupePersistence {
    private val prefs = context.getSharedPreferences("mqttagent_dedupe", Context.MODE_PRIVATE)

    override fun load(): List<String> =
        prefs.getString(KEY, "")?.split('\n')?.filter { it.isNotBlank() } ?: emptyList()

    override fun save(ids: List<String>): Boolean =
        prefs.edit().putString(KEY, ids.joinToString("\n")).commit()

    companion object {
        private const val KEY = "ids"
    }
}

/**
 * IN-13 第 10 项：SharedPreferences 持久化 LRU 升级为 `origin:msgId` 复合键。
 * originInstance 为空（旧 1 参调用）时存裸 msgId，保证旧裸键与新复合键共存自然淘汰；
 * 容量有界，commit 失败回滚内存并返回 false（调用方不 ack、不投递）。
 */
class DedupeStore internal constructor(
    private val persistence: DedupePersistence,
    private val capacity: Int = 600,
) {
    private val ids = LinkedHashSet<String>()
    private val lock = Any()

    init {
        require(capacity >= 500) { "去重容量必须 >= 500" }
        ids.addAll(persistence.load().filter { it.isNotBlank() }.takeLast(capacity))
    }

    constructor(context: Context) : this(SharedPrefsDedupePersistence(context), 600)

    fun recordIfNew(msgId: String): Boolean = recordIfNew(msgId, "")

    fun recordIfNew(msgId: String, originInstance: String): Boolean = synchronized(lock) {
        val key = keyFor(msgId, originInstance)
        if (msgId.isBlank() || ids.contains(key)) return false
        val snapshot = LinkedHashSet(ids)
        ids.add(key)
        while (ids.size > capacity) ids.remove(ids.first())
        if (!persistence.save(ids.toList())) {
            ids.clear()
            ids.addAll(snapshot)
            return false
        }
        true
    }

    /**
     * 精准回滚指定来源的 `(originInstance, msgId)` 复合键（P1-1）：
     * 按 keyFor 精确删除，绝不误删其它 origin 下的同 msgId 记录；commit 失败回滚内存并返回 false。
     */
    fun forget(msgId: String, originInstance: String): Boolean = synchronized(lock) {
        if (msgId.isBlank()) return true
        val key = keyFor(msgId, originInstance)
        if (!ids.contains(key)) return true
        val snapshot = LinkedHashSet(ids)
        ids.remove(key)
        if (!persistence.save(ids.toList())) {
            ids.clear()
            ids.addAll(snapshot)
            return false
        }
        true
    }

    /** 旧单参兼容重载：精确命中裸键/复合键，或按 `:$msgId` 结尾匹配（多实例回滚请用双参重载）。 */
    fun forget(msgId: String): Boolean = synchronized(lock) {
        if (msgId.isBlank()) return true
        val suffix = ":$msgId"
        val matched = ids.filter { it == msgId || it.endsWith(suffix) }
        if (matched.isEmpty()) return true
        val snapshot = LinkedHashSet(ids)
        ids.removeAll(matched.toSet())
        if (!persistence.save(ids.toList())) {
            ids.clear()
            ids.addAll(snapshot)
            return false
        }
        true
    }

    fun contains(msgId: String): Boolean = contains(msgId, "")

    fun contains(msgId: String, originInstance: String): Boolean = synchronized(lock) {
        ids.contains(keyFor(msgId, originInstance))
    }

    fun size(): Int = synchronized(lock) { ids.size }

    fun clear() = synchronized(lock) {
        ids.clear()
        persistence.save(emptyList())
    }

    companion object {
        fun keyFor(msgId: String, originInstance: String): String {
            val origin = originInstance.trim()
            return if (origin.isEmpty()) msgId else "$origin:$msgId"
        }
    }
}
