package com.wuzhu.treedownloader

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.SocketPolicy
import org.junit.After
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.util.concurrent.CountDownLatch
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread

class ReentrantDownloadTest {
    @get:Rule val directory = TemporaryFolder()
    private val root = DownloadGroup("root")
    private val server = MockWebServer()

    private fun task(name: String, group: DownloadGroup = root) =
        group.addTask(server.url("/$name").toString(), File(directory.root, name).path)

    @After fun close() {
        root.destroy()
        server.shutdown()
    }

    // 使用 Unconfined 时，收集器会在 start() 返回前同步执行。
    @Test fun cancellingJobFromQueueObserverAllowsReplacementAfterJoin() = runBlocking {
        val child = task("early")
        launch(Dispatchers.Unconfined) {
            child.snapshot.first { it.state == NodeState.Queued }
            child.start().cancel()
        }
        val job = child.start()
        withTimeout(3000) { job.join() }
        assertTrue(job.isCancelled)
        assertEquals(NodeState.Paused, child.getState())
        assertEquals(child.snapshot.value, root.snapshot.value)
        assertEquals(0, server.requestCount)
        child.destroy()
        server.enqueue(MockResponse().setBody("ok"))
        val replacement = task("early")
        withTimeout(3000) { replacement.download() }
        assertEquals(NodeState.Completed, replacement.getState())
        assertEquals(1, server.requestCount)
    }

    @Test fun destroyingDuringRetryKeepsPathReservedUntilLastRunCloses() = runBlocking {
        val child = task("retry")
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        launch(Dispatchers.Unconfined) {
            child.snapshot.first { it.state == NodeState.Running }
            entered.countDown()
            check(release.await(10, TimeUnit.SECONDS))
        }
        val first = child.start()
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            child.stop()
            val retry = child.start()
            child.destroy()
            withTimeout(3000) { retry.join() }
            assertTrue(retry.isCancelled)
            assertThrows(IllegalArgumentException::class.java) { task("retry") }
        } finally {
            release.countDown()
            withTimeout(3000) { first.join() }
        }
        assertEquals(NodeState.Idle, task("retry").getState())
        assertEquals(0, server.requestCount)
    }

    @Test fun removingQueuedTaskDuringStartStillStartsRemainingSibling() = runBlocking {
        val first = task("first")
        val removed = task("removed")
        val last = task("last")
        server.enqueue(MockResponse().setBody("ok"))
        launch(Dispatchers.Unconfined) {
            first.snapshot.first { it.state == NodeState.Queued }
            first.destroy()
            removed.destroy()
        }
        root.start()
        withTimeout(5000) { last.snapshot.first { it.state == NodeState.Completed } }
        assertEquals(listOf(last), root.children)
        assertEquals("/last", server.takeRequest().path)
        assertEquals(1, server.requestCount)
    }

    @Test fun removingPausedTaskDuringStopDoesNotSkipSibling() = runBlocking {
        val first = task("first")
        val last = task("last")
        repeat(2) { server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE)) }
        launch(Dispatchers.Unconfined) {
            first.snapshot.first { it.state == NodeState.Paused }
            first.destroy()
        }
        root.start()
        root.stop()
        assertEquals(listOf(last), root.children)
        assertEquals(NodeState.Paused, last.getState())
        assertEquals(NodeState.Paused, root.getState())
    }

    @Test fun stoppingRootDuringStartPreventsStartingRemainingDescendants() = runBlocking {
        val branch = root.addGroup("branch")
        val first = task("first", branch)
        val second = task("second", branch)
        val third = task("third")
        launch(Dispatchers.Unconfined) {
            root.snapshot.first { it.state == NodeState.Queued }
            root.stop()
        }
        root.start()
        assertEquals(NodeState.Paused, first.getState())
        assertEquals(NodeState.Idle, second.getState())
        assertEquals(NodeState.Idle, third.getState())
        assertEquals(NodeState.Paused, root.getState())
        assertEquals(0, server.requestCount)
    }

    @Test fun stoppingFromTaskObserverCannotPublishStaleQueueState() = runBlocking {
        val branch = root.addGroup("branch")
        val child = task("first", branch)
        launch(Dispatchers.Unconfined) {
            child.snapshot.first { it.state == NodeState.Queued }
            child.stop()
        }
        child.start().join()
        assertEquals(NodeState.Paused, child.getState())
        assertEquals(child.snapshot.value, branch.snapshot.value)
        assertEquals(child.snapshot.value, root.snapshot.value)
    }

    @Test fun stoppingFromBranchObserverCannotPublishStaleQueueState() = runBlocking {
        val branch = root.addGroup("branch")
        val child = task("first", branch)
        launch(Dispatchers.Unconfined) {
            branch.snapshot.first { it.state == NodeState.Queued }
            branch.stop()
        }
        child.start().join()
        assertEquals(NodeState.Paused, child.getState())
        assertEquals(child.snapshot.value, root.snapshot.value)
    }

    @Test fun registryIsAvailableWhileStopping() = runBlocking {
        val group = Downloader.createDownloadGroup("stop-lock-test")
        try {
            val child = task("blocked", group)
            server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE))
            child.start()
            var available = false
            launch(Dispatchers.Unconfined) {
                child.snapshot.first { it.state == NodeState.Paused }
                // 限制等待时间，防止问题复现时测试线程死锁。
                val lookup = FutureTask { Downloader.findOrCreateDownloadGroup(group.key) }
                thread(isDaemon = true) { lookup.run() }
                available = runCatching { lookup.get(2, TimeUnit.SECONDS) }.getOrNull() === group
            }
            Downloader.stopDownloadGroup(group.key)
            assertTrue("Registry locked while notifying observers", available)
        } finally {
            group.destroy()
        }
    }

    private suspend fun completedTask(): DownloadTask {
        server.enqueue(MockResponse().setBody("original"))
        val child = task("asset")
        child.download()
        assertEquals(NodeState.Completed, child.getState())
        server.enqueue(MockResponse().setBody("changed"))
        return child
    }

    @Test fun destroyingFromPendingObserverPreventsReplacement() = runBlocking {
        val child = completedTask()
        launch(Dispatchers.Unconfined) {
            child.segmentProgress.first { it == SegmentProgress.Pending }
            child.destroy()
        }
        child.download()
        assertTrue(root.children.isEmpty())
        assertEquals("original", File(child.localFileName).readText())
        assertEquals(1, server.requestCount)
    }

    @Test fun stoppingGroupFromPendingObserverCancelsRetry() = runBlocking {
        val child = completedTask()
        launch(Dispatchers.Unconfined) {
            child.segmentProgress.first { it == SegmentProgress.Pending }
            root.stop()
        }
        root.start()
        assertEquals(NodeState.Paused, child.getState())
        assertEquals(NodeState.Paused, root.getState())
        assertEquals(1, server.requestCount)
    }

    @Test fun startingFromPendingObserverJoinsRetry() = runBlocking {
        val child = completedTask()
        server.enqueue(MockResponse().setBody("duplicate"))
        lateinit var nested: Job
        launch(Dispatchers.Unconfined) {
            child.segmentProgress.first { it == SegmentProgress.Pending }
            nested = child.start()
        }
        val retry = child.start()
        joinAll(retry, nested)
        assertSame(retry, nested)
        assertEquals(2, server.requestCount)
        assertEquals("changed", File(child.localFileName).readText())
    }

    @Test fun stoppingDuringProbeDoesNotReturnToRunning() = runBlocking {
        val child = task("probe")
        val states = mutableListOf<NodeState>()
        val collector = launch(Dispatchers.Unconfined) { child.snapshot.collect { states.add(it.state) } }
        launch(Dispatchers.Unconfined) {
            child.segmentProgress.first { it == SegmentProgress.Probing }
            child.stop()
        }
        child.start().join()
        collector.cancelAndJoin()
        assertEquals(NodeState.Paused, child.getState())
        assertFalse(states.dropWhile { it != NodeState.Paused }.contains(NodeState.Running))
        assertEquals(0, server.requestCount)
    }

    @Test fun restartingParentWhileRemovingTaskSkipsDyingTask() = runBlocking {
        restartDuringRemoval(removeBranch = false)
    }

    @Test fun restartingParentWhileRemovingBranchSkipsDyingBranch() = runBlocking {
        restartDuringRemoval(removeBranch = true)
    }

    private suspend fun restartDuringRemoval(removeBranch: Boolean) = coroutineScope {
        val owner = if (removeBranch) root.addGroup("branch") else root
        val child = task("removed", owner)
        val sibling = task("remaining")
        server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE))
        server.enqueue(MockResponse().setBody("ok"))
        val job = child.start()
        assertNotNull(server.takeRequest(3, TimeUnit.SECONDS))
        launch(Dispatchers.Unconfined) {
            child.snapshot.first { it.state == NodeState.Paused }
            root.start()
        }
        if (removeBranch) owner.destroy() else child.destroy()
        job.join()
        withTimeout(3000) { sibling.snapshot.first { it.state == NodeState.Completed } }
        assertEquals(listOf(sibling), root.children)
        assertEquals(2, server.requestCount)
    }

    @Test fun parentStartOverridesPauseOfEarlierAndLaterDescendants() = runBlocking {
        val before = root.addGroup("before")
        val first = task("first", before)
        val middle = task("middle")
        val after = root.addGroup("after").addGroup("nested")
        val last = task("last", after)
        repeat(4) { server.enqueue(MockResponse().setBody("ok")) }
        launch(Dispatchers.Unconfined) {
            middle.snapshot.first { it.state == NodeState.Queued }
            before.stop()
            first.stop()
            middle.stop()
            after.stop()
        }
        root.start()
        val added = task("added", after)
        withTimeout(3000) {
            for (child in listOf(first, middle, last, added)) {
                child.snapshot.first { it.state == NodeState.Completed }
            }
        }
        assertEquals(4, server.requestCount)
    }

    @Test fun parentStopRejectsReentrantStartsAndAllowsIndependentControlAfterReturn() = runBlocking {
        val branch = root.addGroup("before")
        val first = task("first", branch)
        val middle = task("middle")
        val after = root.addGroup("after").addGroup("nested")
        val last = task("last", after)
        repeat(2) { server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE)) }
        first.start()
        middle.start()
        repeat(2) { assertNotNull(server.takeRequest(3, TimeUnit.SECONDS)) }
        lateinit var blocked: Job
        launch(Dispatchers.Unconfined) {
            middle.snapshot.first { it.state == NodeState.Paused }
            branch.start()
            first.start()
            after.start()
            blocked = last.start()
        }
        root.stop()
        assertTrue(blocked.isCancelled)
        assertEquals(NodeState.Paused, first.getState())
        assertEquals(NodeState.Paused, middle.getState())
        assertEquals(NodeState.Idle, last.getState())
        assertEquals(NodeState.Idle, task("added", after).getState())
        assertEquals(2, server.requestCount)

        repeat(2) { server.enqueue(MockResponse().setBody("ok")) }
        branch.start()
        last.download()
        withTimeout(3000) { first.snapshot.first { it.state == NodeState.Completed } }
        assertEquals(NodeState.Completed, last.getState())
        assertEquals(NodeState.Paused, middle.getState())
    }

    @Test fun parentStartResumesManuallyPausedTaskAndBranch() = runBlocking {
        val direct = task("direct")
        val branch = root.addGroup("branch")
        val nested = task("nested", branch)
        repeat(2) { server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE)) }
        root.start()
        repeat(2) { assertNotNull(server.takeRequest(3, TimeUnit.SECONDS)) }
        direct.stop()
        branch.stop()
        assertEquals(NodeState.Paused, root.getState())
        repeat(2) { server.enqueue(MockResponse().setBody("ok")) }
        root.start()
        withTimeout(3000) { root.snapshot.first { it.state == NodeState.Completed } }
        assertEquals(NodeState.Completed, direct.getState())
        assertEquals(NodeState.Completed, nested.getState())
    }

    @Test fun branchControlDoesNotBlockSiblingOrPersistAfterReturn() = runBlocking {
        val branch = root.addGroup("branch")
        val first = task("first", branch)
        val sibling = task("sibling")
        repeat(2) { server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE)) }
        launch(Dispatchers.Unconfined) {
            first.snapshot.first { it.state == NodeState.Queued }
            sibling.start()
        }
        branch.start()
        repeat(2) { assertNotNull(server.takeRequest(3, TimeUnit.SECONDS)) }
        first.stop()
        assertEquals(NodeState.Paused, branch.getState())
        assertEquals(NodeState.Running, sibling.getState())
    }

    @Test fun observersCanControlAnotherTreeWithoutLockInversion() = runBlocking {
        val trees = List(2) { DownloadTree(DownloadConfig()) }
        val roots = trees.map { DownloadGroup("root", it, null, null) }
        val barrier = java.util.concurrent.CyclicBarrier(2)
        val workers = roots.mapIndexed { index, group ->
            val child = task("item$index", group)
            launch(Dispatchers.Unconfined) {
                child.snapshot.first { it.state == NodeState.Queued }
                barrier.await(3, TimeUnit.SECONDS)
                // 如果问题复现，在获取第二把锁之前就让测试失败。
                check(!Thread.holdsLock(trees[index]))
                roots[1 - index].stop()
            }
            FutureTask { group.start() }
        }
        try {
            workers.forEach { thread(isDaemon = true) { it.run() } }
            workers.forEach { it.get(5, TimeUnit.SECONDS) }
            roots.forEach { assertEquals(NodeState.Paused, it.getState()) }
        } finally {
            roots.forEach { it.destroy() }
        }
    }

    @Test fun completionObserverSeesCommittedAncestorsAndCanReplaceTask() = runBlocking {
        val branch = root.addGroup("branch")
        val child = task("asset", branch)
        server.enqueue(MockResponse().setBody("data"))
        server.enqueue(MockResponse().setBody("next"))
        lateinit var replacement: DownloadTask
        launch(Dispatchers.Unconfined) {
            val done = child.snapshot.first { it.state == NodeState.Completed }
            assertEquals(done, branch.snapshot.value)
            assertEquals(done, root.snapshot.value)
            child.destroy()
            replacement = task("asset", branch)
            replacement.start()
        }
        child.download()
        withTimeout(5000) { replacement.snapshot.first { it.state == NodeState.Completed } }
        assertEquals("next", File(child.localFileName).readText())
    }

    @Test fun segmentAndSnapshotObserversAlwaysRunOutsideTreeLock() = runBlocking {
        val tree = DownloadTree(DownloadConfig())
        val group = DownloadGroup("out-of-lock", tree, null, null)
        val child = task("asset", group)
        server.enqueue(MockResponse().setBody("ok"))
        val observers = listOf(child.snapshot, child.segmentProgress, group.snapshot).map { flow ->
            launch(Dispatchers.Unconfined) {
                flow.collect { assertFalse(Thread.holdsLock(tree)) }
            }
        }
        try {
            child.download()
            assertEquals(NodeState.Completed, child.getState())
            assertEquals(group.snapshot.value, group.snapshot.replayCache.single())
        } finally {
            group.destroy()
            observers.forEach { it.cancelAndJoin() }
        }
    }
}
