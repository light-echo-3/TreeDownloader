package com.wuzhu.treedownloader

import kotlinx.coroutines.Dispatchers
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
}
