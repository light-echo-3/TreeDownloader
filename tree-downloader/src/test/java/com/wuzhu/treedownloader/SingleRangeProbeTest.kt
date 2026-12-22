package com.wuzhu.treedownloader

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okio.ByteString
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File

class SingleRangeProbeTest {
    @get:Rule val directory = TemporaryFolder()
    private val server = MockWebServer()
    private val url get() = server.url("/asset").toString()
    private val target get() = File(directory.root, "asset")
    private val temp get() = DownloadFiles(target.path).temp

    @After fun close() = server.shutdown()

    private suspend fun download(md5: String?): DownloadTask = withTimeout(5000) {
        val task = DownloadTask(url, target.path, md5)
        task.download()
        assertEquals(NodeState.Completed, task.getState())
        task
    }

    private suspend fun directDownload(body: String) {
        server.enqueue(MockResponse().setResponseCode(206).setHeader("ETag", "\"$body\"")
            .setHeader("Content-Range", "bytes 0-${body.lastIndex}/${body.length}").setBody(body))
        val before = server.requestCount
        download(ByteString.encodeUtf8(body).md5().hex())
        assertEquals(before + 1, server.requestCount)
        val request = server.takeRequest()
        assertEquals("GET", request.method)
        assertEquals("bytes=0-", request.getHeader("Range"))
        assertEquals(body, target.readText())
        assertNotNull(PublishedFile.read(temp))
    }

    @Test fun expectedMd5SkipsProbeAfterDeletionCorruptionOrVersionChange() = runBlocking {
        directDownload("old")
        assertTrue(target.delete())
        directDownload("old")
        target.writeText("bad")
        directDownload("old")
        directDownload("new")
    }

    @Test fun expectedMd5KeepsProbeForPartialData() = runBlocking {
        temp.parentFile!!.mkdirs()
        val plan = DownloadSegments.open(temp, Representation(url, "\"old\"", 3))
        temp.writeText("o")
        plan.saveTestOffset(temp, plan.segments.single(), 1)
        server.enqueue(MockResponse().setResponseCode(206).setHeader("ETag", "\"old\"")
            .setHeader("Content-Range", "bytes 0-0/3").setBody("o"))
        server.enqueue(MockResponse().setResponseCode(206).setHeader("ETag", "\"old\"")
            .setHeader("Content-Range", "bytes 1-2/3").setBody("ld"))
        download(ByteString.encodeUtf8("old").md5().hex())
        assertEquals(2, server.requestCount)
        assertEquals("bytes=0-0", server.takeRequest().getHeader("Range"))
        assertEquals("bytes=1-2", server.takeRequest().getHeader("Range"))
        assertEquals("old", target.readText())
    }

    @Test fun missingExpectedMd5KeepsConditionalProbeForPublishedFile() = runBlocking {
        directDownload("old")
        server.enqueue(MockResponse().setResponseCode(304).removeHeader("Content-Length").setHeader("ETag", "\"old\""))
        assertEquals(SegmentProgress.Cached, download(null).segmentProgress.value)
        assertEquals(2, server.requestCount)
        val probe = server.takeRequest()
        assertEquals("bytes=0-0", probe.getHeader("Range"))
        assertEquals("\"old\"", probe.getHeader("If-None-Match"))
    }
}
