package com.wuzhu.treedownloader

import androidx.annotation.Keep
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.sync.Semaphore
import okhttp3.CacheControl
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.IOException
import java.io.File

/** 同一棵树共享执行作用域、并发许可和节点更新锁。 */
internal class DownloadTree(val config: DownloadConfig) {
    // 在后台按顺序启动任务，HTTP 请求和文件校验共用 IO 线程池。
    @OptIn(ExperimentalCoroutinesApi::class)
    val starts = Dispatchers.IO.limitedParallelism(1)
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    val permits = Semaphore(config.maxConcurrentRequests)
    val rateLimiter = config.maxBytesPerSecond?.let(::DownloadRateLimiter)
    val destinations = mutableSetOf<File>()

    // 删除子树等嵌套操作随最外层更新一起提交。
    private var pending: MutableList<() -> Unit>? = null

    fun afterUpdate(action: () -> Unit) {
        checkNotNull(pending).add(action)
    }

    fun <T> update(change: () -> T): T {
        val actions = mutableListOf<() -> Unit>()
        try {
            synchronized(this) {
                if (pending != null) return change()
                pending = actions
                try {
                    return change()
                } finally {
                    pending = null
                }
            }
        } finally {
            actions.forEach { it() }
        }
    }
}

@Keep
class DownloadGroup internal constructor(
    val key: String,
    private val tree: DownloadTree,
    parent: DownloadGroup?,
    var client: OkHttpClient?,
    private val members: MutableSet<INode> = linkedSetOf(),
) : INode {
    constructor(key: String, config: DownloadConfig = DownloadConfig(), client: OkHttpClient? = null) :
        this(key, DownloadTree(config), null, client)

    constructor(key: String, limit: Int, client: OkHttpClient? = null) :
        this(key, DownloadConfig(maxConcurrentRequests = limit), client)

    /** 整棵树中的下载组共享根组配置。 */
    val config: DownloadConfig get() = tree.config

    @Volatile
    override var parent = parent
        private set
    private val groupKeys = mutableSetOf<String>()
    override val children: List<INode> get() = synchronized(tree) { members.toList() }

    private val empty = NodeSnapshot(NodeState.Idle, 0, 0)
    private val current = TreeState(tree, empty)
    override val snapshot: StateFlow<NodeSnapshot> = current
    private var totals: GroupTotals? = GroupTotals()
    private val destroyed get() = totals == null
    private val headers = mutableMapOf<String, String>()
    private var warmup: Job? = null
    private var started = false
    private var batch: Batch? = null
    private var contribution: NodeSnapshot? = null

    /** 在 Dispatchers.IO 上执行整批建树操作并返回其结果。每次添加的节点立即生效。 */
    suspend fun <T> buildTree(block: DownloadGroup.() -> T): T =
        withContext(Dispatchers.IO) { block() }

    fun addGroup(key: String): DownloadGroup = synchronized(tree) {
        check(!destroyed) { "下载组已销毁" }
        require(groupKeys.add(key)) { "子组名称重复：$key" }
        DownloadGroup(key, tree, this, client).also {
            it.headers.putAll(headers)
            it.started = started
            members.add(it)
        }
    }

    fun addTask(downloadUrl: String, localFileName: String, md5: String? = null): DownloadTask {
        val files = DownloadFiles(localFileName)
        return tree.update {
            check(!destroyed) { "下载组已销毁" }
            val task = DownloadTask(downloadUrl, localFileName, md5, tree, this, files)
            task.client = client
            task.addHeaders(headers)
            members.add(task)
            changed(task, null, task.snapshot.value)
            if (started) task.setStarted(true)
            task
        }
    }

    /**
     * 并发发送 HEAD 请求，为 [url] 预热连接池。
     * [networkFiles] 表示该源站上预计需要联网下载的文件数。
     * 新的预热会替换本组上一次预热。预热失败不影响下载快照。
     */
    @JvmOverloads
    fun warmUp(url: String, networkFiles: Int, limit: Int = 3): Job = tree.update {
        check(!destroyed) { "下载组已销毁" }
        require(networkFiles >= 0) { "需要联网的文件数不能为负数" }
        val count = minOf(networkFiles, config.maxConcurrentRequests, limit.coerceIn(0, 3))
        val request = Request.Builder().url(url).head().apply {
            headers.forEach { (key, value) -> header(key, value) }
        }.cacheControl(CacheControl.FORCE_NETWORK).build()
        val configuredClient = client
        cancelWarmup()
        tree.scope.launch {
            repeat(count) {
                launch {
                    tree.permits.withPermit {
                        try {
                            (configuredClient ?: defaultDownloadClient).newCall(request).executeCancellable { }
                        } catch (_: IOException) {
                            // 启动下载组时，任务会自行发起下载请求。
                        }
                    }
                }
            }
        }.also { warmup = it }
    }

    fun start() {
        check(startIfAlive()) { "下载组已销毁" }
    }

    private fun cancelWarmup() {
        warmup?.let { job -> tree.afterUpdate { job.cancel() } }
        warmup = null
    }

    private class Batch(val start: Boolean) {
        val remaining = linkedSetOf<DownloadTask>()
    }

    private fun activeBatch(): Batch? = batch ?: parent?.activeBatch()

    /** 任务主动执行与父组相同的操作时，从待处理集合移除，避免父组再次调度。 */
    internal fun claimTask(task: DownloadTask, start: Boolean): Boolean {
        val active = activeBatch() ?: return true
        if (active.start != start) return false
        active.remaining.remove(task)
        return true
    }

    internal fun startIfAlive(): Boolean = tree.update {
        if (destroyed) return@update false
        control(true)
        true
    }

    fun stop(): Unit = tree.update {
        if (!destroyed) control(false)
    }

    private fun control(start: Boolean) {
        if (parent?.activeBatch() != null || batch?.start == start) return
        val operation = Batch(start)
        prepare(operation)
        batch = operation
        tree.afterUpdate { dispatch(operation) }
    }

    // 首次通知观察者前一次性收集任务并更新整棵子树。新增任务只按所在组的状态调度。
    private fun prepare(operation: Batch) {
        batch = null
        started = operation.start
        cancelWarmup()
        for (child in members) {
            when (child) {
                is DownloadGroup -> child.prepare(operation)
                is DownloadTask -> if (started != child.hasActiveRun) operation.remaining.add(child)
            }
        }
    }

    private fun dispatch(operation: Batch) {
        try {
            while (true) {
                val processed = tree.update {
                    if (batch !== operation) return@update false
                    val task = operation.remaining.firstOrNull() ?: return@update false
                    operation.remaining.remove(task)
                    task.setStarted(operation.start)
                    true
                }
                if (!processed) break
            }
        } finally {
            synchronized(tree) { if (batch === operation) batch = null }
        }
    }

    fun destroy(): Unit = tree.update {
        if (destroyed) return@update
        totals = null
        batch = null
        cancelWarmup()
        started = false
        val owner = parent
        parent = null
        if (owner == null) Downloader.unregister(this) else owner.detach(this, contribution)
        contribution = null
        // 父组已扣除整棵子树的进度，子节点销毁时无需逐个移除和重新汇总。
        for (child in members) {
            when (child) {
                is DownloadTask -> child.destroy()
                is DownloadGroup -> child.destroy()
            }
        }
        members.clear()
        groupKeys.clear()
        current.set(NodeSnapshot(NodeState.Paused, 0, 0))
        if (owner == null) tree.afterUpdate { tree.scope.cancel() }
    }

    internal fun detach(child: INode, previous: NodeSnapshot?) {
        if (destroyed) return
        if (child is DownloadGroup) groupKeys.remove(child.key)
        members.remove(child)
        changed(child, previous, null)
    }

    internal fun changed(child: INode, before: NodeSnapshot?, after: NodeSnapshot?) {
        if (before == after) return
        val aggregate = totals ?: return
        val previous = contribution
        val next = aggregate.replace(child, before, after)
        if (previous == next) return
        contribution = next
        current.set(next ?: empty)
        parent?.changed(this, previous, next)
    }

    fun addHeader(key: String, value: String) = synchronized(tree) { headers[key] = value }
    fun addHeaders(headers: Map<String, String>) = synchronized(tree) { this.headers.putAll(headers) }
}
