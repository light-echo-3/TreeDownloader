package com.wuzhu.treedownloader

import org.junit.Assert.assertEquals
import org.junit.Assume.assumeTrue
import org.junit.Test
import java.io.File

class ProgressAggregationBenchmark {
    @Test fun measureWideGroupProgress() {
        assumeTrue(System.getenv("TREE_PROGRESS_BENCH") == "1")
        // Both revisions expose the same private publication point. Drive it under the
        // production tree lock so the timed path needs neither HTTP nor disk writes.
        val publish = DownloadTask::class.java.getDeclaredMethod("publish", NodeSnapshot::class.java)
            .apply { isAccessible = true }
        val active = 8
        val batch = 512
        val step = 256L * 1024
        for (width in listOf(1024, 4096, 8192)) {
            val tree = DownloadTree(DownloadConfig(maxConcurrentRequests = active))
            val root = DownloadGroup("root", tree, null, null)
            try {
                val tasks = List(width) { i ->
                    root.addTask("https://example.invalid/file", File("build/bench/file-$i").absolutePath)
                }
                val queued = NodeSnapshot(NodeState.Queued, 0, null)
                synchronized(tree) { tasks.forEach { publish.invoke(it, queued) } }
                val workers = List(active) { tasks[it * width / active] }
                val samples = mutableListOf<Double>()
                var updates = 0
                repeat(14) { round ->
                    val start = System.nanoTime()
                    repeat(batch) {
                        val task = workers[updates % active]
                        val bytes = (updates / active + 1) * step
                        synchronized(tree) {
                            publish.invoke(task, NodeSnapshot(NodeState.Running, bytes, 1L shl 30))
                        }
                        updates++
                    }
                    val elapsed = System.nanoTime() - start
                    assertEquals(NodeSnapshot(NodeState.Running, updates * step, null), root.snapshot.value)
                    if (round >= 5) samples.add(elapsed.toDouble() / batch / 1000)
                }
                println("progress width=$width batchMeanUs=${samples.joinToString(",")}")
            } finally {
                root.destroy()
            }
        }
    }
}
