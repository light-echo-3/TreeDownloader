package com.wuzhu.treedownloader

import org.junit.Assert.*
import org.junit.Assume.assumeTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.IOException
import java.nio.file.Files

class DownloadRecordTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun optionalSizeLookupStopsAtMissingRecord() {
        val missing = object : File(folder.root, "missing.ranges") {
            override fun isFile() = false
            override fun toPath(): java.nio.file.Path = error("缺失的记录无需进入严格检查")
            override fun getAbsoluteFile(): File = error("缺失的记录无需枚举父目录")
        }
        val md5 = FileChecksum.Md5(okio.ByteString.encodeUtf8("data").md5())
        assertNull(PublishedFile.sizeFromRecord(missing, md5))
    }

    @Test fun missingRecordDoesNotListSiblingFiles() {
        val directory = object : File(folder.root.path) {
            override fun list(): Array<String> = error("不应枚举下载目录")
        }
        val record = object : File(directory, "missing.ranges") {
            override fun getAbsoluteFile(): File = this
            override fun getParentFile(): File = directory
        }
        assertNull(record.openIfPresent())
    }

    @Test fun danglingLinkIsNotTreatedAsAnAbsentRecord() {
        assumeTrue(File.separatorChar == '/')
        val record = File(folder.root, "asset.ranges")
        Files.createSymbolicLink(record.toPath(), File(folder.root, "absent").toPath())
        assertThrows(IOException::class.java) { record.openIfPresent() }
        assertTrue(Files.isSymbolicLink(record.toPath()))
    }
}
