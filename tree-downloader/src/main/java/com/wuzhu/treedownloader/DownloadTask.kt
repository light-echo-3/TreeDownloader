package com.wuzhu.treedownloader

import androidx.annotation.Keep
import com.wuzhu.treedownloader.exceptions.DownloadException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import okhttp3.OkHttpClient
import java.io.IOException
import kotlin.coroutines.resume

@Keep
class DownloadTask internal constructor(
    val downloadUrl: String,
    val localFileName: String,
    val md5: String?,
    private val tree: DownloadTree,
    parent: DownloadGroup?,
    private val files: DownloadFiles = DownloadFiles(localFileName),
    /** 清单指定的整文件字节数。提供时，缓存和新下载的文件都必须符合。 */
    val expectedSize: Long? = null,
) : INode {
    @JvmOverloads
    constructor(
        downloadUrl: String, localFileName: String, md5: String? = null,
        config: DownloadConfig = DownloadConfig(), expectedSize: Long? = null,
    ) : this(downloadUrl, localFileName, md5, DownloadTree(config), null, expectedSize = expectedSize)

    init {
        require(downloadUrl.isNotBlank() && localFileName.isNotBlank())
        require(expectedSize == null || expectedSize >= 0) { "预期文件大小不能为负数" }
    }

    companion object {
        private val activeStates = setOf(NodeState.Queued, NodeState.Running)
    }

    @Volatile
    override var parent = parent
        private set
    override val children: List<INode> = emptyList()
    private val temp = files.temp
    private val current = TreeState(tree, NodeSnapshot(NodeState.Idle, 0, null))
    override val snapshot: StateFlow<NodeSnapshot> = current
    private val currentSegments = TreeState<SegmentProgress>(tree, SegmentProgress.Pending)
    val segmentProgress: StateFlow<SegmentProgress> = currentSegments

    private val fileLock = Mutex()
    private var currentRun: Run? = null
    // 新一轮下载入队时，已暂停的上一轮可能仍在关闭文件。
    private var inFlight = 0
    private val destination = files.target
    private var isDestroyed = false
    private val headers = mutableMapOf<String, String>()
    @Volatile private var configuredClient: OkHttpClient? = null
    var client: OkHttpClient?
        get() = configuredClient ?: defaultDownloadClient
        set(value) { configuredClient = value }

    init {
        synchronized(tree) {
            require(tree.destinations.add(destination)) { "树中已有任务写入 $localFileName" }
        }
    }

    fun addHeader(key: String, value: String) = synchronized(tree) { headers[key] = value }
    fun addHeaders(headers: Map<String, String>) = synchronized(tree) { this.headers.putAll(headers) }

    fun isTempFileExists() = temp.exists()

    /** 调用方持有树锁。暂停中的旧执行可能仍在释放文件，不能复用。 */
    internal val hasActiveRun: Boolean get() = currentRun?.canJoin == true

    /** 正在执行时复用 Job；已完成任务在 IO 线程复验本地文件。 */
    fun start(): Job = tree.update {
        check(!isDestroyed) { "任务已销毁" }
        if (parent?.claimTask(this, start = true) == false) return@update Job().apply { cancel() }
        startLocked()
    }

    /** 快照中的任务可能已在先前的回调中被销毁。 */
    internal fun setStarted(start: Boolean) {
        if (isDestroyed) return
        if (start) startLocked() else stopLocked()
    }

    private fun startLocked(): Job {
        currentRun?.let { if (it.canJoin) return it.job }
        if (getState() == NodeState.Completed) publish(NodeSnapshot(NodeState.Queued, 0, null))
        else setState(NodeState.Queued)
        currentSegments.set(SegmentProgress.Pending)
        inFlight++
        val run = Run()
        currentRun = run
        return run.job
    }

    /** 启动或加入同一次下载。取消等待者只结束等待，暂停传输使用 stop()。 */
    suspend fun download() {
        currentCoroutineContext().ensureActive()
        start().join()
    }

    fun stop(): Unit = tree.update {
        if (parent?.claimTask(this, start = false) != false) stopLocked()
    }

    private fun stopLocked() {
        val run = currentRun ?: return
        if (run.committed != null || getState() !in activeStates) return
        setState(NodeState.Paused)
        tree.afterUpdate { run.job.cancel() }
    }

    fun destroy() = tree.update {
        if (isDestroyed) return@update
        isDestroyed = true
        stopLocked()
        if (inFlight == 0) tree.destinations.remove(destination)
        val group = parent
        parent = null
        if (group == null) tree.afterUpdate { tree.scope.cancel() } else group.detach(this, current.value)
    }

    /** 每次执行独立持有请求配置、协程和已提交的结果。 */
    private inner class Run {
        private val timings = if (tree.config.logTimings) DownloadTimings() else null
        private val requestHeaders = headers.toMap()
        private val httpClient = configuredClient
        var committed: NodeSnapshot? = null
            private set
        val canJoin: Boolean
            get() = getState() in activeStates && (committed != null || !job.isCancelled)

        val job: Job = tree.scope.launch(Dispatchers.Unconfined, start = CoroutineStart.UNDISPATCHED) {
            var failure: Exception? = null
            try {
                // 先进入 try，再等排队通知发完。通知中取消也会经过同一个 finally。
                suspendCancellableCoroutine<Unit> { ready -> tree.afterUpdate { ready.resume(Unit) } }
                fileLock.withLock {
                    check(files.reserve()) { "目标文件正在使用：$localFileName" }
                    try {
                        withContext(tree.starts) {
                            files.checkWorkPaths()
                            try {
                                transfer()
                            } catch (error: CheckpointException) {
                                // 暂停时切回已取消的上下文会丢弃异常，先保留断点提交结果。
                                failure = error
                            }
                        }
                    } finally {
                        files.release()
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                failure = e
            } finally {
                // 释放两处文件占用后再提交结果，确保 join() 返回时结果已可见。
                withContext(NonCancellable + Dispatchers.IO) {
                    finish(failure)
                    timings?.log(temp.name, committed != null)
                }
            }
        }

        private fun finish(failure: Exception?) = tree.update {
            inFlight--
            if (isDestroyed && inFlight == 0) tree.destinations.remove(destination)
            if (currentRun !== this) return@update
            currentRun = null
            val result = committed
            when {
                result != null -> publish(result)
                failure is CheckpointException -> setState(NodeState.Failed(failure))
                getState() !in activeStates -> Unit
                failure != null -> setState(NodeState.Failed(failure))
                else -> setState(NodeState.Paused)
            }
        }

        private fun ensureCurrent() {
            job.ensureActive()
            if (currentRun !== this || isDestroyed || getState() !in activeStates) throw CancellationException()
        }

        private fun onRunning() {
            tree.update {
                ensureCurrent()
                if (getState() == NodeState.Queued) {
                    currentSegments.set(SegmentProgress.Probing)
                    setState(NodeState.Running)
                }
            }
            job.ensureActive()
        }

        private fun onProgress(bytes: Long, total: Long?, segments: SegmentProgress) = tree.update {
            if (currentRun !== this || isDestroyed) return@update
            currentSegments.set(segments)
            val state = if (job.isActive && getState() != NodeState.Paused) NodeState.Running else NodeState.Paused
            publish(NodeSnapshot(state, bytes, total))
        }

        private suspend fun transfer() {
            val expected = FileChecksum.Md5.fromHex(md5)
            val cached = expected != null && withContext(Dispatchers.IO) {
                if (!destination.isFile) return@withContext false
                val size = expectedSize ?: PublishedFile.sizeFromRecord(files.checkpoint, expected)
                (size == null || destination.length() == size) && FileChecksum.matches(destination, expected, job)
            }
            if (cached) return completeFromCache()

            val transfer = RangeTransfer(
                httpClient ?: defaultDownloadClient, downloadUrl, requestHeaders, tree, temp,
                onRunning = ::onRunning, progress = ::onProgress, expectedSize = expectedSize, timings = timings,
            )
            try {
                val candidate = destination.takeIf {
                    expected == null && (expectedSize == null || it.length() == expectedSize)
                }
                val remote = transfer.download(candidate) ?: return completeFromCache()
                withContext(Dispatchers.IO) { publishFile(remote, expected) }
            } catch (error: ChecksumMismatch) {
                files.deletePartial()
                tree.update {
                    ensureCurrent()
                    currentSegments.set(SegmentProgress.Pending)
                    publish(NodeSnapshot(NodeState.Running, 0, null))
                }
                throw error
            }
        }

        private fun completeFromCache() {
            val size = destination.length()
            tree.update {
                ensureCurrent()
                currentSegments.set(SegmentProgress.Cached)
                committed = NodeSnapshot(NodeState.Completed, size, size)
            }
        }

        private fun publishFile(remote: RemoteFile, expected: FileChecksum.Md5?) {
            val checksum = timings?.verify.measure { FileChecksum.verify(temp, expected, remote.checksum, job, timings) }
            val record = PublishedFile(remote.url, remote.etag, checkNotNull(remote.size), checksum)
            timings?.publish.measure {
                synchronized(tree) {
                    ensureCurrent()
                    if (!temp.renameTo(destination)) throw DownloadException("临时文件重命名失败")
                    committed = NodeSnapshot(NodeState.Completed, record.size, record.size)
                }
                try {
                    record.save(temp)
                } catch (_: IOException) {
                    // 重命名成功后，已校验的文件便已发布。缓存记录缺失只会影响后续复用。
                }
            }
        }
    }

    internal fun publish(value: NodeSnapshot) {
        val previous = current.set(value) ?: return
        parent?.changed(this, previous, value)
    }

    private fun setState(state: NodeState) {
        publish(current.value.copy(state = state))
    }
}
