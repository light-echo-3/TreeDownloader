package com.wuzhu.treedownloader

import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.RecordedRequest
import okio.Buffer
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean

class PauseCheckpointTest {
    @get:Rule val directory = TemporaryFolder()
    private val server = MockWebServer()
    private val target get() = File(directory.root, "asset")
    private val prefix = 64 * 1024
    private val bytes = ByteArray(prefix * 4) { (it % 251).toByte() }
    private val tag = "\"v1\""

    @After fun close() = server.shutdown()

    private fun range(start: Int, end: Int, sent: Int = end - start + 1) = MockResponse()
        .setResponseCode(206).setHeader("ETag", tag)
        .setHeader("Content-Range", "bytes $start-$end/${bytes.size}")
        .setBody(Buffer().write(bytes, start, sent))
        .setHeader("Content-Length", end - start + 1)

    private fun stalledDownload(check: suspend (DownloadTask, Job, File) -> Unit) = runBlocking {
        // 只发送一个写入批次，保持连接打开。后续提交不能依赖下一次 read 返回。
        server.enqueue(range(0, bytes.lastIndex, sent = prefix))
        val task = DownloadTask(server.url("/asset").toString(), target.path)
        val temp = DownloadFiles(target.path).temp
        val job = task.start()
        try {
            withTimeout(5000) {
                while (temp.length() < prefix) delay(1)
                check(task, job, temp)
            }
        } finally {
            task.destroy()
            withTimeout(5000) { job.join() }
        }
    }

    @Test fun pauseCommitsPendingBytesAndResumeFetchesOnlyTheSuffix() = stalledDownload { task, job, _ ->
        assertEquals(0L, task.snapshot.value.downloadedBytes)
        task.stop()
        job.join()
        assertEquals(NodeState.Paused, task.getState())
        assertEquals(prefix.toLong(), task.snapshot.value.downloadedBytes)

        server.enqueue(range(0, 0))
        server.enqueue(range(prefix, bytes.lastIndex))
        task.download()
        assertEquals(NodeState.Completed, task.getState())
        assertEquals(3, server.requestCount)
        assertEquals("bytes=0-", server.takeRequest().getHeader("Range"))
        assertEquals("bytes=0-0", server.takeRequest().getHeader("Range"))
        val suffix = server.takeRequest()
        assertEquals("bytes=$prefix-${bytes.lastIndex}", suffix.getHeader("Range"))
        assertEquals(tag, suffix.getHeader("If-Range"))
        assertArrayEquals(bytes, target.readBytes())
    }

    @Test fun timerCommitsWrittenBytesWhileNetworkReadIsBlocked() = stalledDownload { task, _, temp ->
        val progress = task.snapshot.first { it.downloadedBytes == prefix.toLong() }
        assertEquals(NodeState.Running, progress.state)
        val version = Representation(task.downloadUrl, tag, bytes.size.toLong())
        assertEquals(prefix.toLong(), DownloadSegments.open(temp, version).downloaded)
    }

    @Test fun failedCommitStopsAllWritersAndRetryUsesOnlyDurableOffsets() = failedMultiRangeCommit(false)

    @Test fun failedMultiRangePauseKeepsOldCheckpoint() = failedMultiRangeCommit(true)

    private fun failedMultiRangeCommit(pause: Boolean) = runBlocking {
        val requests = ConcurrentLinkedQueue<String>()
        val retry = AtomicBoolean()
        server.setDispatcher(object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                val bounds = request.getHeader("Range")!!.removePrefix("bytes=")
                val (start, end) = bounds.split('-').map(String::toInt)
                if (end == 0) return range(0, 0)
                requests.add(bounds)
                return if (retry.get()) range(start, end) else range(start, end, prefix)
            }
        })
        val config = DownloadConfig(segmentSizeBytes = 2L * prefix)
        val task = DownloadTask(server.url("/two").toString(), target.path, config = config)
        val temp = DownloadFiles(target.path).temp
        try {
            withTimeout(5000) {
                val job = task.start()
                while (requests.size < 2 || temp.length() < 3L * prefix) delay(1)
                checkCommitFailure(task, job, temp, pause)
                retry.set(true)
                task.download()
                assertEquals(NodeState.Completed, task.getState())
                assertEquals(requests.toList().take(2).sorted(), requests.toList().drop(2).sorted())
                assertArrayEquals(bytes, target.readBytes())
            }
        } finally {
            task.destroy()
        }
    }

    @Test fun failedTimerCommitCancelsBlockedCallAndKeepsOldCheckpoint() =
        stalledDownload { task, job, temp -> checkCommitFailure(task, job, temp, pause = false) }

    @Test fun failedPauseCommitDoesNotReportUnsavedBytes() =
        stalledDownload { task, job, temp -> checkCommitFailure(task, job, temp, pause = true) }

    private suspend fun checkCommitFailure(task: DownloadTask, job: Job, temp: File, pause: Boolean) {
        val checkpoint = DownloadSegments.checkpoint(temp)
        val previous = checkpoint.readBytes()
        val staging = recordStagingFile(checkpoint)
        assertTrue(staging.mkdir())
        if (pause) task.stop()
        job.join()
        assertTrue("state=${task.getState()}", (task.getState() as? NodeState.Failed)?.cause is CheckpointException)
        assertEquals(0L, task.snapshot.value.downloadedBytes)
        assertArrayEquals(previous, checkpoint.readBytes())
        assertTrue(staging.delete())
    }
}
