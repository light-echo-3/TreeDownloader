package com.wuzhu.treedownloader

import kotlinx.coroutines.runBlocking
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okio.ByteString
import org.junit.After
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.IOException

class ExpectedSizeTest {
    @get:Rule val folder = TemporaryFolder()
    private val server = MockWebServer()
    private val url get() = server.url("/asset").toString()
    private val target get() = File(folder.root, "asset")
    private val group = DownloadGroup("root")

    @After fun close() {
        group.destroy()
        server.shutdown()
    }

    @Test fun negativeSizeIsRejectedBeforeAddingTask() {
        assertThrows(IllegalArgumentException::class.java) { group.addTask(url, target.path, expectedSize = -1) }
        assertTrue(group.children.isEmpty())
        assertEquals(0L, group.addTask(url, target.path, expectedSize = 0).expectedSize)
    }

    @Test fun matchingMd5CannotOverrideExpectedSizeForCacheOrDownload() = runBlocking {
        target.writeText("old")
        val md5 = ByteString.encodeUtf8("old").md5().hex()
        val task = group.addTask(url, target.path, md5, expectedSize = 4)
        server.enqueue(MockResponse().setBody("old"))
        task.download()
        assertEquals(1, server.requestCount)
        assertTrue((task.getState() as NodeState.Failed).cause is IOException)
        assertEquals("old", target.readText())
        assertFalse(task.isTempFileExists())
    }

    @Test fun mismatchedProbePreservesExistingCheckpoint() = runBlocking {
        val temp = DownloadFiles(target.path).temp
        temp.parentFile!!.mkdirs()
        val plan = DownloadSegments.open(temp, Representation(url, "\"original\"", 4))
        temp.writeText("ab")
        plan.saveTestOffset(temp, plan.segments.single(), 2)
        val checkpoint = DownloadSegments.checkpoint(temp)
        val before = checkpoint.readBytes()
        server.enqueue(MockResponse().setResponseCode(206).setHeader("ETag", "\"different\"")
            .setHeader("Content-Range", "bytes 0-0/3").setBody("x"))
        val task = group.addTask(url, target.path, expectedSize = 4)
        task.download()
        assertTrue(task.getState() is NodeState.Failed)
        assertEquals(1, server.requestCount)
        assertEquals("ab", temp.readText())
        assertArrayEquals(before, checkpoint.readBytes())
    }

    @Test fun wrongSizeExcludesPublishedFileFromConditionalRequest() = runBlocking {
        server.enqueue(MockResponse().setBody("old").setHeader("ETag", "\"old\""))
        val first = DownloadTask(url, target.path)
        first.download()
        assertEquals(NodeState.Completed, first.getState())
        server.takeRequest()

        server.enqueue(MockResponse().setBody("next"))
        val next = DownloadTask(url, target.path, expectedSize = 4)
        next.download()
        assertEquals(NodeState.Completed, next.getState())
        assertEquals(2, server.requestCount)
        assertNull(server.takeRequest().getHeader("If-None-Match"))
        assertEquals("next", target.readText())
    }

    @Test fun wrongSizeWithoutContentLengthPreservesTargetAndAllowsRetry() = runBlocking {
        target.writeText("old")
        val task = group.addTask(url, target.path, expectedSize = 0)
        server.enqueue(MockResponse().setChunkedBody("unexpected", 2))
        task.download()
        assertTrue((task.getState() as NodeState.Failed).cause is ChecksumMismatch)
        assertEquals("old", target.readText())
        assertFalse(task.isTempFileExists())
        assertEquals(0L, group.snapshot.value.downloadedBytes)

        server.enqueue(MockResponse().setBody(""))
        task.download()
        assertEquals(NodeState.Completed, task.getState())
        assertEquals("", target.readText())
    }

    @Test fun shortChunkedResponseClearsProgressAndRetrySkipsProbe() = runBlocking {
        target.writeText("old")
        val task = group.addTask(url, target.path, expectedSize = 4)
        server.enqueue(MockResponse().setChunkedBody("abc", 2))
        task.download()
        assertTrue((task.getState() as NodeState.Failed).cause is ChecksumMismatch)
        assertEquals("old", target.readText())
        assertFalse(task.isTempFileExists())
        assertEquals(0L, group.snapshot.value.downloadedBytes)
        server.takeRequest()

        server.enqueue(MockResponse().setChunkedBody("data", 2))
        task.download()
        assertEquals(NodeState.Completed, task.getState())
        assertEquals("bytes=0-", server.takeRequest().getHeader("Range"))
        assertEquals("data", target.readText())
    }

    @Test fun correctSizeStillRequiresLocalMd5AndThenWorksOffline() = runBlocking {
        target.writeText("bad")
        val md5 = ByteString.encodeUtf8("new").md5().hex()
        val task = group.addTask(url, target.path, md5, expectedSize = 3)
        server.enqueue(MockResponse().setBody("new"))
        task.download()
        assertEquals(NodeState.Completed, task.getState())
        assertEquals("new", target.readText())
        server.enqueue(MockResponse().setResponseCode(503))
        task.download()
        assertEquals(SegmentProgress.Cached, task.segmentProgress.value)
        assertEquals(1, server.requestCount)
    }

    @Test fun matchingRecordedMd5SkipsReadingTruncatedFileAndStillChecksSameSize() = runBlocking {
        val md5 = ByteString.encodeUtf8("data").md5().hex()
        server.enqueue(MockResponse().setBody("data"))
        DownloadTask(url, target.path, md5).download()
        assertEquals("data", target.readText())

        val task = group.addTask(url, target.path, md5.uppercase())
        target.writeText("da")
        // 读取旧文件计算 MD5 会失败，按完成记录的大小即可判定失效。
        try {
            assertTrue(target.setReadable(false, false))
            org.junit.Assume.assumeFalse(target.canRead())
            server.enqueue(MockResponse().setBody("data"))
            task.download()
            assertEquals(NodeState.Completed, task.getState())
        } finally {
            target.setReadable(true)
        }
        target.writeText("fake")
        server.enqueue(MockResponse().setBody("data"))
        task.download()
        assertEquals("data", target.readText())
        assertEquals(3, server.requestCount)
    }

    @Test fun irrelevantOrUnreadableRecordDoesNotBlockOfflineMd5Verification() = runBlocking {
        val temp = DownloadFiles(target.path).temp
        temp.parentFile!!.mkdirs()
        val checkpoint = DownloadSegments.checkpoint(temp)
        val digest = ByteString.encodeUtf8("data").md5()
        target.writeText("data")
        val task = group.addTask(url, target.path, digest.hex())
        server.enqueue(MockResponse().setResponseCode(503))
        PublishedFile(url, null, 3, FileChecksum.Md5(ByteString.encodeUtf8("old").md5())).save(temp)
        task.download()
        assertEquals(SegmentProgress.Cached, task.segmentProgress.value)
        checkpoint.writeText("broken")
        task.download()
        assertEquals(SegmentProgress.Cached, task.segmentProgress.value)
        assertTrue(checkpoint.delete() && checkpoint.mkdir())
        task.download()
        assertEquals(SegmentProgress.Cached, task.segmentProgress.value)
        assertEquals(0, server.requestCount)
    }

    @Test fun explicitSizeTakesPriorityOverRecordedSize() = runBlocking {
        val temp = DownloadFiles(target.path).temp
        temp.parentFile!!.mkdirs()
        val digest = ByteString.encodeUtf8("data").md5()
        PublishedFile(url, null, 3, FileChecksum.Md5(digest)).save(temp)
        target.writeText("data")
        server.enqueue(MockResponse().setResponseCode(503))
        val task = group.addTask(url, target.path, digest.hex(), expectedSize = 4)
        task.download()
        assertEquals(SegmentProgress.Cached, task.segmentProgress.value)
        assertEquals(0, server.requestCount)
    }
}
