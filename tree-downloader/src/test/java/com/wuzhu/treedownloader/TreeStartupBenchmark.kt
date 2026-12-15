package com.wuzhu.treedownloader

import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test
import java.io.File
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.system.measureNanoTime

class TreeStartupBenchmark {
    @Test fun measureBuildAndFirstQueue() = runBlocking {
        assumeTrue(System.getenv("TREE_STARTUP_BENCH") == "1")
        suspend fun measure(width: Int, warmup: Boolean) {
            val paths = List(width) { File("build/bench/file-$it").absolutePath }
            val tree = DownloadTree(DownloadConfig(maxConcurrentRequests = 8))
            val root = DownloadGroup("root", tree, null, null)
            val ready = CountDownLatch(1)
            val release = CountDownLatch(1)
            // Occupy the serial start dispatcher so root.start() queues real jobs
            // but no file check or HTTP request can advance a task to Running.
            tree.scope.launch(tree.starts) {
                ready.countDown()
                release.await()
            }
            try {
                assertTrue(ready.await(10, TimeUnit.SECONDS))
                val build = measureNanoTime {
                    for (path in paths) root.addTask("https://example.invalid/file", path)
                }
                assertEquals(width, root.children.size)
                assertEquals(NodeState.Idle, root.getState())

                val queue = measureNanoTime { root.start() }
                assertEquals(NodeState.Queued, root.getState())
                assertTrue(root.children.all { it.getState() == NodeState.Queued })
                if (!warmup) println("startup width=$width buildMs=${build / 1e6} queueMs=${queue / 1e6}")
            } finally {
                try {
                    root.destroy()
                } finally {
                    release.countDown()
                    tree.scope.coroutineContext.job.join()
                }
            }
        }
        repeat(2) { measure(1024, warmup = true) }
        for (width in listOf(1024, 4096, 8192)) measure(width, warmup = false)
    }
}
