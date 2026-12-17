package com.wuzhu.treedownloader

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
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
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread

class DownloadBatchTest {
    @get:Rule val directory = TemporaryFolder()
    private val server = MockWebServer()
    private val root = DownloadGroup("root")

    private fun DownloadGroup.file(name: String) =
        addTask(server.url("/$name").toString(), File(directory.root, name).path)

    @After fun close() {
        root.destroy()
        server.shutdown()
    }

    // 暂时阻塞首次通知，让快速任务在批次继续调度前完成。
    private suspend fun duringStart(first: DownloadTask, action: suspend () -> Unit) = coroutineScope {
        val entered = CountDownLatch(1)
        val resume = CountDownLatch(1)
        launch(Dispatchers.Unconfined) {
            first.snapshot.first { it.state == NodeState.Queued }
            entered.countDown()
            check(resume.await(10, TimeUnit.SECONDS))
        }
        val start = FutureTask { root.start() }
        thread(isDaemon = true) { start.run() }
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            withTimeout(5000) { action() }
        } finally {
            resume.countDown()
            start.get(5, TimeUnit.SECONDS)
        }
    }

    @Test fun taskAddedToLaterBranchIsDownloadedOnlyOnce() = runBlocking {
        val first = root.file("first")
        val branch = root.addGroup("later").addGroup("nested")
        val calls = AtomicInteger()
        server.setDispatcher(object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                if (request.path == "/late" && calls.incrementAndGet() > 1) {
                    return MockResponse().setResponseCode(503)
                }
                return MockResponse().setBody("ok")
            }
        })
        duringStart(first) {
            val late = branch.file("late")
            late.snapshot.first { it.state == NodeState.Completed }
        }
        withTimeout(5000) {
            root.snapshot.first { it.state == NodeState.Completed || it.state is NodeState.Failed }
        }
        assertEquals(1, calls.get())
        assertEquals(NodeState.Completed, root.getState())
        assertEquals(4L, root.snapshot.value.downloadedBytes)
    }

    @Test fun manuallyStartedPendingTaskIsNotStartedAgainByBatch() = runBlocking {
        val first = root.file("first")
        val later = root.file("later")
        repeat(3) { server.enqueue(MockResponse().setBody("ok")) }
        duringStart(first) { later.download() }
        withTimeout(5000) { root.snapshot.first { it.state == NodeState.Completed } }
        assertEquals(2, server.requestCount)
    }

    @Test fun newlyAddedBranchInheritsStopUntilNextStart() = runBlocking {
        val first = root.file("first")
        val branch = root.addGroup("later")
        server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE))
        root.start()
        assertNotNull(server.takeRequest(5, TimeUnit.SECONDS))
        lateinit var added: DownloadGroup
        launch(Dispatchers.Unconfined) {
            first.snapshot.first { it.state == NodeState.Paused }
            added = branch.addGroup("added")
            assertEquals(NodeState.Idle, added.file("during").getState())
        }
        root.stop()
        assertEquals(NodeState.Idle, added.file("after").getState())
        repeat(3) { server.enqueue(MockResponse().setBody("ok")) }
        root.start()
        withTimeout(5000) { root.snapshot.first { it.state == NodeState.Completed } }
        assertEquals(4, server.requestCount)
    }

    @Test fun immediateRetryOwnsItsHeadersJobAndFinalState() = runBlocking {
        val child = root.file("retry")
        server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE))
        server.enqueue(MockResponse().setBody("new"))
        child.addHeader("X-Version", "first")
        val old = child.start()
        assertEquals("first", server.takeRequest(5, TimeUnit.SECONDS)?.getHeader("X-Version"))
        child.stop()
        child.addHeader("X-Version", "second")
        val retry = child.start()
        child.addHeader("X-Version", "future")
        assertNotSame(old, retry)
        withTimeout(5000) { retry.join(); old.join() }
        assertEquals("second", server.takeRequest(5, TimeUnit.SECONDS)?.getHeader("X-Version"))
        assertEquals(NodeState.Completed, child.getState())
        assertEquals(child.snapshot.value, root.snapshot.value)
        assertEquals("new", File(child.localFileName).readText())
    }

    @Test fun taskRunningAtBatchStartIsNotRecheckedWhenItFinishesEarly() = runBlocking {
        val first = root.file("first")
        val running = root.addGroup("later").file("running")
        val release = CountDownLatch(1)
        server.setDispatcher(object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                if (request.path == "/running") check(release.await(5, TimeUnit.SECONDS))
                return MockResponse().setBody("ok")
            }
        })
        val original = running.start()
        try {
            assertNotNull(server.takeRequest(5, TimeUnit.SECONDS))
            duringStart(first) {
                release.countDown()
                original.join()
                assertEquals(NodeState.Completed, running.getState())
            }
            withTimeout(5000) { root.snapshot.first { it.state == NodeState.Completed } }
            assertEquals(2, server.requestCount)
        } finally {
            release.countDown()
        }
    }

    @Test fun replacingPendingBranchDoesNotStartRemovedOrReplacementTaskTwice() = runBlocking {
        val first = root.file("first")
        val branch = root.addGroup("later")
        val removed = branch.file("asset")
        repeat(3) { server.enqueue(MockResponse().setBody("ok")) }
        duringStart(first) {
            branch.destroy()
            val added = root.addGroup("later").file("asset")
            added.snapshot.first { it.state == NodeState.Completed }
        }
        withTimeout(5000) { root.snapshot.first { it.state == NodeState.Completed } }
        assertNull(removed.parent)
        assertEquals(NodeState.Idle, removed.getState())
        assertEquals(2, server.requestCount)
    }
}
