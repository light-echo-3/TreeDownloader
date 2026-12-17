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

    // Unconfined runs the collector inline while start() still holds the tree lock.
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

    @Test fun registryIsAvailableWhileStoppingUnderTreeLock() = runBlocking {
        val group = Downloader.createDownloadGroup("stop-lock-test")
        try {
            val child = task("blocked", group)
            server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE))
            child.start()
            var available = false
            launch(Dispatchers.Unconfined) {
                child.snapshot.first { it.state == NodeState.Paused }
                // Bound the wait so a regression cannot deadlock the test worker.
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
}
