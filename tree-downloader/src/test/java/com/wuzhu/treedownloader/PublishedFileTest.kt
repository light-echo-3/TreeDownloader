package com.wuzhu.treedownloader

import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okio.ByteString
import org.junit.After
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.RandomAccessFile

class PublishedFileTest {
    @get:Rule val directory = TemporaryFolder()
    private val server = MockWebServer()
    private val target get() = File(directory.root, "target")
    private val temp get() = DownloadFiles(target.path).temp
    private val staging get() = recordStagingFile(DownloadSegments.checkpoint(temp))
    private val tag = "\"one\""
    private val payload = "123456789"
    private val digest = ByteString.encodeUtf8(payload).md5()

    @After fun close() = server.shutdown()

    private suspend fun download(header: String = "first", md5: String? = null, path: String = "/asset"): DownloadTask {
        val task = DownloadTask(server.url(path).toString(), target.path, md5)
        task.addHeader("Authorization", header)
        task.download()
        return task
    }

    private fun range(start: Int, end: Int) = MockResponse().setResponseCode(206)
        .setHeader("ETag", tag)
        .setHeader("Content-Range", "bytes $start-$end/9")
        .setBody(payload.substring(start, end + 1))

    // 模拟旧记录或损坏的记录。最后一个字段是带两字节长度的 Base64 摘要。
    private fun replaceStoredMd5(value: String) {
        RandomAccessFile(DownloadSegments.checkpoint(temp), "rw").use { file ->
            file.seek(file.length() - digest.base64().length - 2)
            file.writeUTF(value)
            file.setLength(file.filePointer)
        }
    }

    @Test fun unpaddedMd5ReusesPublishedFileWithoutEtag() = runBlocking {
        repeat(2) {
            server.enqueue(MockResponse().setBody(payload).setHeader("Content-MD5", digest.base64().trimEnd('=')))
        }
        assertEquals(NodeState.Completed, download().getState())
        val second = download()
        assertEquals(NodeState.Completed, second.getState())
        assertEquals(SegmentProgress.Cached, second.segmentProgress.value)
        assertEquals(payload, target.readText())
        assertEquals(2, server.requestCount)
    }

    @Test fun unpaddedMd5InCheckpointMatchesWholeRangeOnRetry() = runBlocking {
        temp.parentFile!!.mkdirs()
        val version = Representation(server.url("/asset").toString(), tag, 9)
        DownloadSegments.open(temp, version, checksum = FileChecksum.Md5(digest))
        replaceStoredMd5(digest.base64().trimEnd('='))
        assertEquals(FileChecksum.Md5(digest), DownloadSegments.open(temp, version).checksum)
        server.enqueue(range(0, 0))
        server.enqueue(range(0, 8).setHeader("Content-MD5", digest.base64()))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
        assertEquals(2, server.requestCount)
        server.takeRequest()
        assertEquals(tag, server.takeRequest().getHeader("If-Range"))
    }

    @Test fun equivalentMd5HeadersAreNotConflicting() = runBlocking {
        server.enqueue(MockResponse().setBody(payload)
            .addHeader("Content-MD5", digest.base64())
            .addHeader("Content-MD5", digest.base64().trimEnd('=')))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
    }

    @Test fun invalidCallerMd5FailsBeforeNetworkOrCheckpointChanges() = runBlocking {
        target.writeText("original")
        saveTwoCompletedRanges()
        val checkpoint = DownloadSegments.checkpoint(temp)
        val saved = checkpoint.readBytes()
        for (invalid in listOf("abc", "z".repeat(32))) {
            val task = withTimeout(5000) { download(md5 = invalid) }
            assertTrue((task.getState() as NodeState.Failed).cause is IllegalArgumentException)
            assertEquals("original", target.readText())
            assertEquals(payload, temp.readText())
            assertArrayEquals(saved, checkpoint.readBytes())
        }
        assertEquals(0, server.requestCount)
    }

    @Test fun publishedRangesReuseWithCurrentHeadersAndPersistOnlyRepresentationMetadata() = runBlocking {
        server.enqueue(range(0, 8))
        assertEquals(NodeState.Completed, download("private-token-one").getState())
        assertEquals("bytes=0-", server.takeRequest().getHeader("Range"))
        val record = PublishedFile.read(temp)!!
        assertEquals(server.url("/asset").toString(), record.url)
        assertEquals(tag, record.etag)
        assertEquals(9L, record.size)
        assertEquals(FileChecksum.Md5(digest), record.checksum)
        assertFalse(DownloadSegments.checkpoint(temp).readText(Charsets.ISO_8859_1).contains("private-token"))

        server.enqueue(MockResponse().setResponseCode(304).removeHeader("Content-Length").setHeader("ETag", tag)
            .setHeader(OssCrc64.HEADER, "11051210869376104954"))
        assertEquals(SegmentProgress.Cached, download("private-token-two").segmentProgress.value)
        val check = server.takeRequest()
        assertEquals("private-token-two", check.getHeader("Authorization"))
        assertEquals(tag, check.getHeader("If-None-Match"))
        assertEquals(2, server.requestCount)

        server.enqueue(MockResponse().setBody("abcdefghi").setHeader("ETag", "\"two\""))
        assertEquals(NodeState.Completed, download("private-token-three").getState())
        assertEquals("abcdefghi", target.readText())
        assertEquals("\"two\"", PublishedFile.read(temp)!!.etag)
        assertEquals(3, server.requestCount)
    }

    @Test fun sequentialFileReusesByRemoteChecksumOrCallerMd5ButNeverBySizeAlone() = runBlocking {
        val response = { MockResponse().setBody(payload).setHeader("Content-MD5", digest.base64()) }
        server.enqueue(response())
        assertEquals(NodeState.Completed, download(md5 = digest.hex()).getState())
        assertNull(PublishedFile.read(temp)!!.etag)
        assertEquals(SegmentProgress.Cached, download(md5 = digest.hex()).segmentProgress.value)
        assertEquals(1, server.requestCount)

        server.enqueue(response())
        assertEquals(SegmentProgress.Cached, download("fresh").segmentProgress.value)
        server.enqueue(MockResponse().setBody("abcdefghi").setHeader("ETag", "W/\"weak\""))
        assertEquals(SegmentProgress.Sequential, download().segmentProgress.value)
        assertEquals("abcdefghi", target.readText())
        server.enqueue(MockResponse().setResponseCode(503))
        assertTrue(download().getState() is NodeState.Failed)
        assertEquals("abcdefghi", target.readText())
    }

    @Test fun matchingRemoteVersionStillChecksLocalBytesAndFinalRedirectUrl() = runBlocking {
        server.enqueue(MockResponse().setResponseCode(302).setHeader("Location", "/first"))
        server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag))
        download()
        assertEquals(server.url("/first").toString(), PublishedFile.read(temp)!!.url)
        target.writeText("bad bytes")
        server.enqueue(MockResponse().setResponseCode(302).setHeader("Location", "/first"))
        server.enqueue(MockResponse().setResponseCode(304).removeHeader("Content-Length").setHeader("ETag", tag))
        server.enqueue(MockResponse().setResponseCode(302).setHeader("Location", "/first"))
        server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
        server.enqueue(MockResponse().setResponseCode(302).setHeader("Location", "/other"))
        server.enqueue(MockResponse().setBody("new bytes").setHeader("ETag", tag))
        assertEquals(SegmentProgress.Sequential, download().segmentProgress.value)
        assertEquals("new bytes", target.readText())
        assertEquals(server.url("/other").toString(), PublishedFile.read(temp)!!.url)
    }

    private fun saveTwoCompletedRanges() {
        temp.parentFile!!.mkdirs()
        val version = Representation(server.url("/asset").toString(), tag, 9)
        val plan = DownloadSegments.open(temp, version, segmentSizeBytes = 5)
        temp.writeText(payload)
        for (segment in plan.segments) plan.saveTestOffset(temp, segment, segment.endExclusive)
    }

    @Test fun damagedRangeIsDownloadedAgainWithoutDiscardingValidSibling() = runBlocking {
        saveTwoCompletedRanges()
        RandomAccessFile(temp, "rw").use { it.writeBytes("XX") }
        server.enqueue(range(0, 0))
        server.enqueue(range(0, 4))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
        assertEquals(2, server.requestCount)
        server.takeRequest()
        assertEquals("bytes=0-4", server.takeRequest().getHeader("Range"))
    }

    @Test fun allRangesWrittenBeforeVerificationCannotMarkOldTargetComplete() = runBlocking {
        target.writeText("old bytes")
        temp.parentFile!!.mkdirs()
        val plan = DownloadSegments.open(temp, Representation(server.url("/asset").toString(), tag, 9))
        plan.remember(FileChecksum.Md5(digest))
        temp.writeText("bad bytes")
        plan.saveTestOffset(temp, plan.segments.single(), 9)
        assertNull(PublishedFile.read(temp))
        server.enqueue(range(0, 0))
        assertTrue(download().getState() is NodeState.Failed)
        assertEquals("old bytes", target.readText())
        assertNull(PublishedFile.read(temp))
    }

    @Test fun cleanupRemovesAbandonedStagingFileButKeepsPublishedRecord() {
        target.writeText(payload)
        temp.parentFile!!.mkdirs()
        val published = PublishedFile("https://example.test/asset", tag, target.length(), FileChecksum.Md5(digest))
        published.save(temp)
        staging.writeText("incomplete")
        temp.writeText("partial")

        assertTrue(Downloader.deleteTempFile(target.path))
        assertFalse(staging.exists())
        assertFalse(temp.exists())
        assertEquals(published, PublishedFile.read(temp))
        assertEquals(payload, target.readText())
    }

    @Test fun missingCompletionRecordAfterRenameRecoversWithoutTrustingTheTarget() = runBlocking {
        temp.parentFile!!.mkdirs()
        assertTrue(staging.mkdir()) // 模拟文件已发布但尚未写入记录时发生的 IO 错误。
        server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag))
        target.writeText("previous")
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
        assertNull(PublishedFile.read(temp))
        assertTrue(staging.delete())
        server.enqueue(MockResponse().setBody("new bytes").setHeader("ETag", "\"two\""))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals("new bytes", target.readText())
        assertEquals("\"two\"", PublishedFile.read(temp)!!.etag)
    }

    @Test fun renameFailureKeepsVerifiedRangesForRetryAndNeverWritesCompletionEarly() = runBlocking {
        assertTrue(target.mkdir())
        server.enqueue(range(0, 8))
        assertTrue(download().getState() is NodeState.Failed)
        assertNull(PublishedFile.read(temp))
        assertEquals(payload, temp.readText())
        assertTrue(target.delete())
        server.enqueue(range(0, 0))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
        assertEquals(tag, PublishedFile.read(temp)!!.etag)
        assertEquals(2, server.requestCount)
    }

    @Test fun rangedProbeConfirmsCrcButWeakNotModifiedCannotConfirmVersion() = runBlocking {
        val crc = "11051210869376104954"
        server.enqueue(range(0, 8).setHeader(OssCrc64.HEADER, crc))
        download()
        assertEquals(FileChecksum.Crc64(crc.toULong()), PublishedFile.read(temp)!!.checksum)
        server.enqueue(range(0, 0).removeHeader("ETag").setHeader(OssCrc64.HEADER, crc))
        assertEquals(SegmentProgress.Cached, download("rotated").segmentProgress.value)
        server.enqueue(MockResponse().setResponseCode(304).removeHeader("Content-Length").setHeader("ETag", "W/\"one\""))
        server.enqueue(MockResponse().setBody("new bytes"))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals("new bytes", target.readText())
        assertEquals(4, server.requestCount)
    }

    @Test fun truncatedChecksumTrailerNeverBecomesAnUncheckedRecord() = runBlocking {
        temp.parentFile!!.mkdirs()
        val version = Representation(server.url("/asset").toString(), tag, 9)
        val plan = DownloadSegments.open(temp, version)
        plan.remember(FileChecksum.Crc64(11051210869376104954uL))
        temp.writeText("bad bytes")
        plan.saveTestOffset(temp, plan.segments.single(), 9)
        RandomAccessFile(DownloadSegments.checkpoint(temp), "rw").use { it.setLength(it.length() - 9) }
        server.enqueue(range(0, 0))
        server.enqueue(range(0, 8))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
        assertEquals(2, server.requestCount)
    }

    @Test fun stopDuringRecordWriteCannotUndoPublication() = runBlocking {
        val mkfifo = File("/usr/bin/mkfifo")
        org.junit.Assume.assumeTrue("Requires POSIX FIFO", mkfifo.canExecute())
        staging.parentFile!!.mkdirs()
        assertEquals(0, ProcessBuilder(mkfifo.path, staging.path).start().waitFor())
        val root = DownloadGroup("publish")
        val child = root.addTask(server.url("/asset").toString(), target.path)
        server.enqueue(MockResponse().setBody(payload))
        val job = child.start()
        try {
            // 重命名后，写入记录的线程会阻塞在临时命名管道上，直到读端打开。
            withTimeout(5000) { while (!target.isFile) delay(5) }
            child.stop()
        } finally {
            RandomAccessFile(staging, "rw").use { withTimeout(5000) { job.join() } }
            root.stop()
        }
        assertEquals(payload, target.readText())
        assertEquals(NodeState.Completed, child.getState())
        assertEquals(child.snapshot.value, root.snapshot.value)
        root.destroy()
    }

    @Test fun rangeValidatorOnlyGoesToTheProbedRedirectTarget() = runBlocking {
        MockWebServer().use { origin ->
            repeat(2) {
                origin.enqueue(MockResponse().setResponseCode(302).setHeader("Location", server.url("/asset")))
            }
            server.enqueue(range(0, 0))
            server.enqueue(range(0, 8))
            val task = DownloadTask(origin.url("/redirect").toString(), target.path,
                config = DownloadConfig(segmentSizeBytes = 9))
            task.download()
            assertEquals(NodeState.Completed, task.getState())
            assertEquals(payload, target.readText())
            assertEquals(2, origin.requestCount)
            assertEquals(2, server.requestCount)
            repeat(2) { assertNull(origin.takeRequest().getHeader("If-Range")) }
            assertNull(server.takeRequest().getHeader("If-Range"))
            assertEquals(tag, server.takeRequest().getHeader("If-Range"))
        }
    }

    @Test fun savedTagIsScopedToExactUrlIncludingRedirects() = runBlocking {
        server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag))
        download()
        server.takeRequest()
        MockWebServer().use { other ->
            server.enqueue(MockResponse().setResponseCode(302).setHeader("Location", other.url("/asset")))
            other.enqueue(MockResponse().setBody("foreign").setHeader("ETag", tag))
            assertEquals(NodeState.Completed, download().getState())
            assertEquals(tag, server.takeRequest().getHeader("If-None-Match"))
            assertNull(other.takeRequest().getHeader("If-None-Match"))

            server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag))
            download()
            assertNull(server.takeRequest().getHeader("If-None-Match"))
            server.enqueue(MockResponse().setBody("new path"))
            download(path = "/another")
            assertNull(server.takeRequest().getHeader("If-None-Match"))
        }
    }

    @Test fun malformedStoredValidatorDoesNotBlockFreshDownload() = runBlocking {
        target.writeText(payload)
        temp.parentFile!!.mkdirs()
        val url = server.url("/asset").toString()
        PublishedFile(url, "\"bad\nvalue\"", 9, FileChecksum.Md5(digest)).save(temp)
        server.enqueue(MockResponse().setBody("new bytes").setHeader("ETag", tag))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals("new bytes", target.readText())
        assertNull(server.takeRequest().getHeader("If-None-Match"))
        assertEquals(tag, PublishedFile.read(temp)!!.etag)
    }

    @Test fun truncatedTailKeepsVerifiedPrefixWhenResuming() = runBlocking {
        saveTwoCompletedRanges()
        RandomAccessFile(temp, "rw").use { it.setLength(7) }

        server.enqueue(range(0, 0))
        server.enqueue(range(5, 8))
        server.enqueue(MockResponse().setBody(payload)) // 用于检测是否意外回退到全量下载。
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
        server.takeRequest()
        assertEquals("bytes=5-8", server.takeRequest().getHeader("Range"))
        assertEquals(2, server.requestCount)
    }

    @Test fun trailingIdentityDoesNotHideAnEncodedBody() = runBlocking {
        target.writeText("original")
        server.enqueue(MockResponse().addHeader("Content-Encoding", "gzip")
            .addHeader("Content-Encoding", "identity").setBody("encoded bytes"))
        assertTrue(download().getState() is NodeState.Failed)
        assertEquals("original", target.readText())
    }

    @Test fun invalidFullProbeCannotConfirmMatchingCachedFile() = runBlocking {
        server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag))
        assertEquals(NodeState.Completed, download().getState())
        val record = PublishedFile.read(temp)

        // 即使版本和长度与本地记录相同，也要先拒绝带有区间标头的完整响应。
        server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag)
            .setHeader("Content-Range", "bytes 0-8/9"))
        assertTrue(download().getState() is NodeState.Failed)
        assertEquals(payload, target.readText())
        assertEquals(record, PublishedFile.read(temp))
        assertEquals(2, server.requestCount)
    }

    @Test fun invalidFullFallbackPreservesResumableRanges() = runBlocking {
        target.writeText("original")
        saveTwoCompletedRanges()
        val checkpoint = DownloadSegments.checkpoint(temp)
        val saved = checkpoint.readBytes()
        // 分块探测回退后，也必须在清除断点前校验完整响应。
        for (invalid in listOf(
            MockResponse().setHeader("Content-Encoding", "gzip"),
            MockResponse().setHeader("Content-Range", "bytes 0-2/9"),
            MockResponse().addHeader("Content-MD5", "one").addHeader("Content-MD5", "two"),
            MockResponse().setHeader("Content-MD5", "not!base64"),
            MockResponse().setHeader("Content-MD5", "YQ=="),
        )) {
            server.enqueue(MockResponse().setResponseCode(416))
            server.enqueue(invalid.setBody("new"))
            assertTrue(download().getState() is NodeState.Failed)
            assertEquals("original", target.readText())
            assertEquals(payload, temp.readText())
            assertArrayEquals(saved, checkpoint.readBytes())
        }
        assertEquals(10, server.requestCount)
    }

    @Test fun conflictingRangeHeadersRequireFreshFullResponse() = runBlocking {
        server.enqueue(range(0, 8).removeHeader("Content-Range")
            .addHeader("Content-Range", "bytes 9-17/18")
            .addHeader("Content-Range", "bytes 0-8/9"))
        server.enqueue(MockResponse().setBody("full response"))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals("full response", target.readText())
        assertEquals(2, server.requestCount)
    }

    @Test fun conflictingTagsCannotConfirmCachedFile() = runBlocking {
        server.enqueue(MockResponse().setHeader("ETag", tag).setBody(payload))
        download()
        server.enqueue(MockResponse().setResponseCode(304).removeHeader("Content-Length")
            .addHeader("ETag", "\"different\"").addHeader("ETag", tag))
        server.enqueue(MockResponse().setBody("updated"))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals("updated", target.readText())
    }

    @Test fun conflictingWholeFileDigestsCannotPublish() = runBlocking {
        target.writeText("original")
        server.enqueue(MockResponse().setBody(payload)
            .addHeader("Content-MD5", ByteString.encodeUtf8("other").md5().base64())
            .addHeader("Content-MD5", digest.base64()))
        assertTrue(download().getState() is NodeState.Failed)
        assertEquals("original", target.readText())
    }

    @Test fun conflictingWholeFileCrcValuesCannotPublish() = runBlocking {
        target.writeText("original")
        server.enqueue(MockResponse().setBody(payload)
            .addHeader(OssCrc64.HEADER, "0")
            .addHeader(OssCrc64.HEADER, "11051210869376104954"))
        assertTrue(download().getState() is NodeState.Failed)
        assertEquals("original", target.readText())
    }

    @Test fun malformedCheckpointMd5IsRebuiltOnFirstRetry() = runBlocking {
        temp.parentFile!!.mkdirs()
        val version = Representation(server.url("/asset").toString(), tag, 9)
        val plan = DownloadSegments.open(temp, version, checksum = FileChecksum.Md5(digest))
        temp.writeText(payload)
        plan.saveTestOffset(temp, plan.segments.single(), 9)
        replaceStoredMd5("not!base64")
        server.enqueue(range(0, 0))
        server.enqueue(range(0, 8).setHeader("Content-MD5", digest.base64()))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals(payload, target.readText())
        assertEquals(2, server.requestCount)
    }

    @Test fun shortDigestCannotAuthorizeConditionalRequest() = runBlocking {
        target.writeText(payload)
        temp.parentFile!!.mkdirs()
        val url = server.url("/asset").toString()
        PublishedFile(url, tag, 9, FileChecksum.Md5(digest)).save(temp)
        replaceStoredMd5("YQ==")
        server.enqueue(MockResponse().setBody("updated").setHeader("ETag", tag))
        assertEquals(NodeState.Completed, download().getState())
        assertNull(server.takeRequest().getHeader("If-None-Match"))
        assertEquals("updated", target.readText())
    }

    @Test fun conflictingLengthsNeverReplaceTarget() = runBlocking {
        for (value in listOf("3", "9, 3", "-1", "invalid")) {
            target.writeText("original")
            server.enqueue(MockResponse().setBody(payload).addHeader("Content-Length", value))
            assertTrue(download().getState() is NodeState.Failed)
            assertEquals("original", target.readText())
        }
    }

    @Test fun notModifiedWithDifferentLengthCannotValidateCache() = runBlocking {
        server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag))
        download()
        server.enqueue(MockResponse().setResponseCode(304).setHeader("ETag", tag)
            .setHeader("Content-Length", "6"))
        server.enqueue(MockResponse().setBody("abcdef"))
        assertEquals(NodeState.Completed, download().getState())
        assertEquals("abcdef", target.readText())
        assertEquals(3, server.requestCount)
    }

    @Test fun conflictingRangeLengthsCannotReplaceTarget() = runBlocking {
        target.writeText("original")
        server.enqueue(range(0, 0))
        server.enqueue(range(0, 8).removeHeader("Content-Length")
            .addHeader("Content-Length", "3").addHeader("Content-Length", "9"))
        val task = DownloadTask(server.url("/asset").toString(), target.path,
            config = DownloadConfig(segmentSizeBytes = 9))
        task.download()
        assertTrue(task.getState() is NodeState.Failed)
        assertEquals("original", target.readText())
        assertEquals(2, server.requestCount)
    }

    @Test fun notModifiedWithMatchingLengthReusesVerifiedFile() = runBlocking {
        server.enqueue(MockResponse().setBody(payload).setHeader("ETag", tag))
        download()
        server.enqueue(MockResponse().setResponseCode(304).setHeader("ETag", tag)
            .setHeader("Content-Length", payload.length))
        server.enqueue(MockResponse().setResponseCode(500))
        val cached = download()
        assertEquals(NodeState.Completed, cached.getState())
        assertEquals(SegmentProgress.Cached, cached.segmentProgress.value)
        assertEquals(2, server.requestCount)
    }
}
