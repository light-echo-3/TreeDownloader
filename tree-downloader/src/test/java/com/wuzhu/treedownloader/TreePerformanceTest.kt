package com.wuzhu.treedownloader

import kotlinx.coroutines.*
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.IOException
import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class TreePerformanceTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun onlyChangedSnapshotsReturnThePreviousContribution() {
        val tree = DownloadTree(DownloadConfig())
        val initial = NodeSnapshot(NodeState.Idle, 0, null)
        val running = NodeSnapshot(NodeState.Running, 1, 2)
        val state = TreeState(tree, initial)
        try {
            tree.update {
                assertSame(initial, state.set(running))
                assertNull(state.set(running.copy()))
                assertSame(running, state.set(NodeSnapshot(NodeState.Completed, 2, 2)))
            }
            assertEquals(NodeState.Completed, state.value.state)
        } finally {
            tree.scope.cancel()
        }
    }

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
        val files = DownloadFiles(target.path)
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
        var removals = 0
            private set

        override fun remove(element: INode): Boolean {
            removals++
            return super.remove(element)
        }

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

    @Test fun destroyingAGroupClearsMembersInOnePass() {
        val members = CountingMembers()
        val tree = DownloadTree(DownloadConfig())
        val root = DownloadGroup("root", tree, null, null, members)
        val branch = root.addGroup("branch")
        val nested = branch.addTask("http://example.invalid", folder.newFile().path)
        val failed = root.addTask("http://example.invalid", folder.newFile().path)
        tree.update { failed.publish(NodeSnapshot(NodeState.Failed(IOException()), 1, 2)) }
        val before = members.visits

        root.destroy()
        root.destroy()
        assertEquals(2, members.visits - before)
        assertEquals(0, members.removals)
        assertTrue(root.children.isEmpty())
        assertTrue(branch.children.isEmpty())
        assertNull(nested.parent)
        assertNull(failed.parent)
        assertTrue(tree.destinations.isEmpty())
        assertEquals(NodeSnapshot(NodeState.Paused, 0, 0), root.snapshot.value)
    }

    @Test fun destroyingFailedSubtreeKeepsOnlySurvivingProgress() {
        val tree = DownloadTree(DownloadConfig())
        val root = DownloadGroup("root", tree, null, null)
        try {
            val branch = root.addGroup("remove")
            val failed = branch.addTask("http://example.invalid", folder.newFile().path)
            val sibling = root.addTask("http://example.invalid", folder.newFile().path)
            tree.update {
                failed.publish(NodeSnapshot(NodeState.Failed(IOException()), 1, 2))
                sibling.publish(NodeSnapshot(NodeState.Completed, 3, 3))
            }
            assertTrue(root.getState() is NodeState.Failed)
            branch.destroy()
            assertEquals(sibling.snapshot.value, root.snapshot.value)
            assertEquals(listOf(sibling), root.children)
            assertEquals(NodeSnapshot(NodeState.Paused, 0, 0), branch.snapshot.value)
            root.addGroup("remove").addTask("http://example.invalid", failed.localFileName)
            assertEquals(NodeSnapshot(NodeState.Idle, 3, null), root.snapshot.value)
        } finally {
            root.destroy()
        }
    }

    @Test fun removingEmptyGroupsPreservesZeroByteCompletion() {
        val tree = DownloadTree(DownloadConfig())
        val root = DownloadGroup("root", tree, null, null)
        try {
            val branch = root.addGroup("branch")
            val task = branch.addTask("http://example.invalid", folder.newFile().path)
            tree.update { task.publish(NodeSnapshot(NodeState.Completed, 0, 0)) }
            val empty = root.addGroup("empty")
            empty.addGroup("nested")
            empty.destroy()
            assertEquals(listOf(branch), root.children)
            assertEquals(NodeSnapshot(NodeState.Completed, 0, 0), root.snapshot.value)

            root.addGroup("empty")
            branch.destroy()
            assertEquals(NodeSnapshot(NodeState.Idle, 0, 0), root.snapshot.value)
        } finally {
            root.destroy()
        }
    }

    @Test fun removingLastLeafDoesNotScanSiblings() {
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
            assertEquals(visitsAfterSetup, members.visits)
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
            fun update(state: NodeState, bytes: Long, total: Long?, expectedVisits: Int) {
                val snapshot = NodeSnapshot(state, bytes, total)
                val before = members.visits
                tree.update { task.publish(snapshot) }
                assertEquals(expectedVisits, members.visits - before)
                assertEquals(snapshot, branch.snapshot.value)
                assertEquals(snapshot, root.snapshot.value)
            }
            update(NodeState.Queued, 0, null, 0)
            update(NodeState.Running, 0, null, 0)
            update(NodeState.Running, 5, null, 0)
            update(NodeState.Running, 6, 10, 0)
            update(NodeState.Running, 6, 10, 0) // 重复上报不能重复累计进度。
            update(NodeState.Running, 2, 10, 0)
            update(NodeState.Completed, 10, 10, 0)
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

    @Test fun wideGroupTransitionsAndRemovalsDoNotRescanSiblings() {
        val members = CountingMembers()
        val tree = DownloadTree(DownloadConfig())
        val root = DownloadGroup("wide", tree, null, null, members)
        try {
            val tasks = List(1024) { root.addTask("http://example.invalid", File(folder.root, "$it").path) }
            val before = members.visits
            for (task in tasks) {
                tree.update { task.publish(NodeSnapshot(NodeState.Running, 1, 2)) }
                tree.update { task.publish(NodeSnapshot(NodeState.Completed, 2, 2)) }
            }
            assertEquals(NodeSnapshot(NodeState.Completed, 2048, 2048), root.snapshot.value)
            val failures = List(2) { NodeState.Failed(IllegalStateException("failure $it")) }
            failures.forEachIndexed { index, state ->
                tree.update { tasks[index].publish(NodeSnapshot(state, 1, null)) }
            }
            assertTrue(root.getState() is NodeState.Failed)
            tasks[0].destroy()
            assertEquals(NodeSnapshot(failures[1], 2045, null), root.snapshot.value)
            tasks[1].destroy()
            assertEquals(NodeSnapshot(NodeState.Completed, 2044, 2044), root.snapshot.value)
            assertEquals(before, members.visits)
        } finally {
            root.destroy()
        }
    }
}
