package com.wuzhu.treedownloader

import android.os.Build
import androidx.annotation.ChecksSdkIntAtLeast
import java.io.*
import java.nio.file.Files
import java.nio.file.LinkOption

/** 同一份附属文件用于保存续传计划或已发布文件的校验记录。 */
internal data class PublishedFile(val url: String, val etag: String?, val size: Long, val checksum: FileChecksum) {
    fun save(temp: File) = writeRecord(DownloadSegments.checkpoint(temp)) { out ->
        out.writeInt(MAGIC)
        out.writeUTF(url)
        out.writeUTF(etag.orEmpty())
        out.writeLong(size)
        out.writeChecksum(checksum)
    }

    companion object {
        private const val MAGIC = 0x52585031

        // 仅用于提前排除大小不符的本地文件。记录不可读时仍可用调用方的 MD5 离线校验。
        fun sizeFromRecord(file: File, md5: FileChecksum.Md5): Long? = try {
            // 可选的大小查询无需区分文件缺失与权限错误，避免旧版 Android 枚举目录。
            if (file.isFile) readFile(file)?.takeIf { it.checksum == md5 }?.size else null
        } catch (_: IOException) {
            null
        }

        fun read(temp: File): PublishedFile? {
            val file = DownloadSegments.checkpoint(temp)
            if (!file.parentFile!!.exists()) return null
            return readFile(file)
        }

        private fun readFile(file: File): PublishedFile? {
            return readRecord(file) { input ->
                if (input.readInt() != MAGIC) return@readRecord null
                val url = input.readUTF()
                val etag = input.readUTF().ifEmpty { null }
                if (etag != null && !STRONG_ETAG.matches(etag)) return@readRecord null
                val size = input.readLong()
                val checksum = input.readChecksum() ?: return@readRecord null
                if (size < 0 || checksum == FileChecksum.Crc64(null)) return@readRecord null
                PublishedFile(url, etag, size, checksum)
            }
        }
    }
}

private class InvalidRecord : IOException()

/** 缺失或格式损坏的记录可重建，其他读写错误必须向上传递，避免误删断点。 */
internal fun <T : Any> readRecord(file: File, decode: (DataInputStream) -> T?): T? =
    file.openIfPresent()?.use { stream ->
        val input = DataInputStream(stream.buffered())
        try {
            decode(input)?.takeIf { input.read() == -1 }
        } catch (_: EOFException) {
            null
        } catch (_: UTFDataFormatException) {
            null
        } catch (_: InvalidRecord) {
            null
        }
    }

internal fun DataOutputStream.writeChecksum(value: FileChecksum?) {
    when (value) {
        null -> writeByte(0)
        is FileChecksum.Md5 -> {
            writeByte(2)
            writeUTF(value.bytes.base64())
        }
        is FileChecksum.Crc64 -> {
            if (value.value == null) writeByte(3) else {
                writeByte(1)
                writeLong(value.value.toLong())
            }
        }
    }
}

internal fun DataInputStream.readChecksum(): FileChecksum? = when (readUnsignedByte()) {
    0 -> null
    1 -> FileChecksum.Crc64(readLong().toULong())
    2 -> FileChecksum.Md5.fromBase64(readUTF()) ?: throw InvalidRecord()
    3 -> FileChecksum.Crc64(null)
    else -> throw InvalidRecord()
}

internal fun recordStagingFile(record: File) = File(record.path + ".new")

internal fun writeRecord(record: File, write: (DataOutputStream) -> Unit) {
    val staging = recordStagingFile(record)
    staging.outputStream().use { file ->
        val output = DataOutputStream(file.buffered())
        write(output)
        output.flush()
        file.fd.sync()
    }
    if (!staging.renameTo(record)) throw IOException("无法替换下载记录：$record")
}

@ChecksSdkIntAtLeast(api = 26)
private fun supportsNioFiles() = System.getProperty("java.vm.name") != "Dalvik" || Build.VERSION.SDK_INT >= 26

internal fun File.openIfPresent(): FileInputStream? {
    if (supportsNioFiles()) {
        // 只有确认路径不存在才可重建。权限错误和断开的符号链接都交给打开操作报告。
        return if (Files.notExists(toPath(), LinkOption.NOFOLLOW_LINKS)) null else inputStream()
    }
    // 旧版 Android 无法通过 FileNotFoundException 区分文件缺失和访问失败。
    return try {
        inputStream()
    } catch (error: FileNotFoundException) {
        if (exists()) throw error
        val names = absoluteFile.parentFile?.list() ?: throw error
        if (name in names) throw error
        null
    }
}
