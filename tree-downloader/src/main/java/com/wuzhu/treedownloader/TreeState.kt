package com.wuzhu.treedownloader

import kotlinx.coroutines.InternalCoroutinesApi
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow

/**
 * 节点和祖先的状态在同一把树锁下同步提交。通知只负责唤醒观察者，
 * 即使通知延迟或发生重入，观察者读到的也是最新提交的状态。
 */
internal class TreeState<T : Any>(private val tree: DownloadTree, initial: T) : StateFlow<T> {
    private var committed = initial
    private val changes = MutableStateFlow(Any())

    override val value: T get() = synchronized(tree) { committed }
    override val replayCache: List<T> get() = listOf(value)

    /** 持有树锁时更新，返回被替换的旧值。值未变化时返回 null。 */
    fun set(next: T): T? {
        val previous = committed
        if (previous == next) return null
        committed = next
        tree.afterUpdate { changes.value = Any() }
        return previous
    }

    @OptIn(InternalCoroutinesApi::class)
    override suspend fun collect(collector: FlowCollector<T>): Nothing {
        var previous: T? = null
        changes.collect {
            val next = value
            if (previous != next) {
                previous = next
                collector.emit(next)
            }
        }
    }
}

/** 每个非空子节点贡献一份快照。null 表示节点不存在或子组为空。 */
internal class GroupTotals {
    private var running = 0
    private var queued = 0
    private var paused = 0
    private var idle = 0
    private var completed = 0
    private val failures = linkedMapOf<INode, NodeState.Failed>()
    private var unknown = 0
    private var total = 0L
    private var downloaded = 0L

    fun replace(child: INode, before: NodeSnapshot?, after: NodeSnapshot?): NodeSnapshot? {
        if (before != null) count(child, before, -1)
        if (after != null) count(child, after, 1)
        val state = when {
            running > 0 -> NodeState.Running
            queued > 0 -> NodeState.Queued
            failures.isNotEmpty() -> failures.values.first()
            paused > 0 -> NodeState.Paused
            idle > 0 -> NodeState.Idle
            completed > 0 -> NodeState.Completed
            else -> return null
        }
        return NodeSnapshot(state, downloaded, if (unknown == 0) total else null)
    }

    private fun count(child: INode, snapshot: NodeSnapshot, delta: Int) {
        when (val state = snapshot.state) {
            NodeState.Running -> running += delta
            NodeState.Queued -> queued += delta
            NodeState.Idle -> idle += delta
            NodeState.Paused -> paused += delta
            NodeState.Completed -> completed += delta
            is NodeState.Failed -> if (delta > 0) failures[child] = state else failures.remove(child)
        }
        downloaded += delta * snapshot.downloadedBytes
        if (snapshot.totalBytes == null) unknown += delta else total += delta * snapshot.totalBytes
    }
}
