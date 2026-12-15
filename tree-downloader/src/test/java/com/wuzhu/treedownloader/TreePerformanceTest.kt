package com.wuzhu.treedownloader

import kotlinx.coroutines.*
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class TreePerformanceTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun buildTreeRunsOffCallerThreadAndReturnsTheAddedNode() = runBlocking {
        val caller = Thread.currentThread()
        val root = DownloadGroup("root")
        try {
            val task = root.buildTree {
                assertNotSame(caller, Thread.currentThread())
                addGroup("branch").addTask("https://example.invalid/file", File(folder.root, "file").path)
            }
            assertSame(task, root.children.single().children.single())
            assertSame(caller, Thread.currentThread())
        } finally {
            root.destroy()
        }
    }

    @Test fun startReservesImmediatelyButChecksWorkPathsOnTheWorker() = runBlocking {
        val tree = DownloadTree(DownloadConfig(maxConcurrentRequests = 1))
        val target = folder.newFile().apply { writeText("ab") }
        val files = DownloadFiles(target.path, null)
        val task = DownloadTask("https://example.invalid/file", target.path,
            "187ef4436122d1cc2f40dc2b92f0eba0", tree, null, files)
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        tree.scope.launch(tree.starts) {
            entered.countDown()
            release.await(10, TimeUnit.SECONDS)
        }
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            files.temp.parentFile!!.mkdirs()
            Files.createSymbolicLink(files.temp.toPath(), target.toPath())
            val job = task.start()
            assertEquals(NodeState.Queued, task.getState())
            assertFalse(files.reserve())
            assertTrue(files.temp.delete())
            release.countDown()
            job.join()
            assertEquals(NodeState.Completed, task.getState())
            assertEquals(SegmentProgress.Cached, task.segmentProgress.value)

            Files.createSymbolicLink(files.temp.toPath(), target.toPath())
            task.start().join()
            assertTrue(task.getState() is NodeState.Failed)
        } finally {
            release.countDown()
            task.destroy()
        }
    }

    private class CountingMembers : LinkedHashSet<INode>() {
        var visits = 0
            private set

        override fun iterator(): MutableIterator<INode> {
            val original = super.iterator()
            return object : MutableIterator<INode> by original {
                override fun next(): INode {
                    visits++
                    return original.next()
                }
            }
        }
    }

    @Test fun unchangedBranchSkipsRootRefreshAndChangedBranchScansRootOnce() {
        val members = CountingMembers()
        val root = DownloadGroup("root", DownloadTree(DownloadConfig()), null, null, members)
        try {
            val branch = root.addGroup("branch")
            root.addGroup("empty")
            val first = branch.addTask("http://example.invalid", File(folder.root, "first").path)
            val second = branch.addTask("http://example.invalid", File(folder.root, "second").path)
            val visitsAfterSetup = members.visits
            first.destroy()
            assertEquals(visitsAfterSetup, members.visits)
            assertEquals(NodeSnapshot(NodeState.Idle, 0, null), root.snapshot.value)

            second.destroy()
            assertEquals(visitsAfterSetup + 2, members.visits)
            assertEquals(NodeSnapshot(NodeState.Idle, 0, 0), root.snapshot.value)
        } finally {
            root.destroy()
        }
    }

    @Test fun addingTasksFirstQueueAndByteChangesSkipSiblingScans() {
        val members = CountingMembers()
        val tree = DownloadTree(DownloadConfig())
        val root = DownloadGroup("root", tree, null, null, members)
        try {
            val branch = root.addGroup("branch")
            val beforeAdd = members.visits
            val task = branch.addTask("http://example.invalid", File(folder.root, "file").path)
            assertEquals(beforeAdd, members.visits)
            val publish = DownloadTask::class.java.getDeclaredMethod("publish", NodeSnapshot::class.java)
                .apply { isAccessible = true }
            fun update(state: NodeState, bytes: Long, total: Long?, expectedVisits: Int) {
                val snapshot = NodeSnapshot(state, bytes, total)
                val before = members.visits
                synchronized(tree) { publish.invoke(task, snapshot) }
                assertEquals(expectedVisits, members.visits - before)
                assertEquals(snapshot, branch.snapshot.value)
                assertEquals(snapshot, root.snapshot.value)
            }
            update(NodeState.Queued, 0, null, 0)
            update(NodeState.Running, 0, null, 1)
            update(NodeState.Running, 5, null, 0)
            update(NodeState.Running, 6, 10, 1)
            update(NodeState.Running, 2, 10, 0)
            update(NodeState.Completed, 10, 10, 1)
            assertThrows(IllegalArgumentException::class.java) { root.addGroup("branch") }
        } finally {
            root.destroy()
        }
    }

    @Test fun addingAnIdleLeafToACompletedSubtreeUpdatesOnlyItsAncestors() = runBlocking {
        val root = DownloadGroup("root")
        try {
            val branch = root.addGroup("branch")
            val done = folder.newFile().apply { writeText("ab") }
            branch.addTask("http://example.invalid", done.path, "187ef4436122d1cc2f40dc2b92f0eba0").download()
            val completed = NodeSnapshot(NodeState.Completed, 2, 2)
            assertEquals(completed, root.snapshot.value)
            val other = root.addGroup("other")
            val pending = other.addGroup("inner").addTask("http://example.invalid", File(folder.root, "new").path)
            assertEquals(NodeSnapshot(NodeState.Idle, 2, null), root.snapshot.value)
            assertEquals(completed, branch.snapshot.value)
            pending.destroy()
            assertEquals(completed, root.snapshot.value)
            other.destroy()
            assertTrue(root.addGroup("other").children.isEmpty())
        } finally {
            root.destroy()
        }
    }
}
