package com.wuzhu.treedownloader

import androidx.annotation.Keep
import com.wuzhu.treedownloader.exceptions.DownloadException
import okhttp3.OkHttpClient
import java.util.concurrent.ConcurrentHashMap

/**
 * @author hardy（2021 年 3 月 10 日）
 */
@Keep
object Downloader {
    private val downloadGroups = ConcurrentHashMap<String, DownloadGroup>()

    /** 仅在注册新根组时读取，已有下载树继续使用原客户端。 */
    @Volatile var client: OkHttpClient? = null

    /** 创建共享分块参数和 HTTP 并发上限的根组。 */
    @JvmOverloads
    @JvmStatic
    @Synchronized
    fun createDownloadGroup(key: String, config: DownloadConfig = DownloadConfig()): DownloadGroup {
        if (downloadGroups.containsKey(key)) {
            throw DownloadException("key重复：：以key=$key 创建的任务已经存在")
        }
        val downloadGroup = DownloadGroup(key, config, client)
        downloadGroups[key] = downloadGroup
        return downloadGroup
    }

    @JvmStatic
    fun findDownloadGroup(key: String): DownloadGroup? = downloadGroups[key]

    @JvmOverloads
    @JvmStatic
    @Synchronized
    fun findOrCreateDownloadGroup(key: String, config: DownloadConfig = DownloadConfig()): DownloadGroup {
        return downloadGroups[key] ?: createDownloadGroup(key, config)
    }

    @Suppress("unused")
    @JvmStatic
    fun getDownloadGroups() = downloadGroups.toMap()

    @JvmOverloads
    @JvmStatic
    fun startDownloadGroup(key: String, config: DownloadConfig = DownloadConfig()): DownloadGroup {
        // 获取树锁或通知观察者前，必须先释放注册表锁。
        while (true) {
            val group = findOrCreateDownloadGroup(key, config)
            if (group.startIfAlive()) return group
            // 从查找到启动期间，该实例已被其他线程销毁并注销。
        }
    }

    @JvmStatic
    fun stopDownloadGroup(key: String) {
        findDownloadGroup(key)?.stop()
    }

    @JvmStatic
    fun destroyAllGroup() {
        downloadGroups.values.toList().forEach { it.destroy() }
    }

    @JvmStatic
    fun destroyGroup(key: String) {
        findDownloadGroup(key)?.destroy()
    }

    internal fun unregister(group: DownloadGroup) {
        downloadGroups.remove(group.key, group)
    }

    @JvmStatic
    fun deleteTempFile(localFile: String): Boolean {
        val files = DownloadFiles(localFile)
        if (!files.reserve()) return false
        return try {
            files.checkWorkPaths()
            files.deletePartial()
        } finally {
            files.release()
        }
    }
}
