package com.wuzhu.treedownloader

import com.wuzhu.treedownloader.utils.MD5Utils
import kotlinx.coroutines.Job
import okhttp3.Response
import okio.ByteString
import java.io.File
import java.io.IOException

internal class ChecksumMismatch(message: String) : IOException(message)

/** 完整文件的校验值。分块响应中的 Content-MD5 不写入下载计划。 */
internal sealed class FileChecksum {
    /** 内部只比较摘要字节，Base64 的填充方式不影响缓存或续传。 */
    data class Md5(val bytes: ByteString) : FileChecksum() {
        companion object {
            fun fromBase64(value: String): Md5? =
                ByteString.decodeBase64(value)?.takeIf { it.size() == 16 }?.let(::Md5)

            fun fromHex(value: String?): Md5? {
                if (value.isNullOrBlank()) return null
                require(value.length == 32) { "预期 MD5 必须是 32 位十六进制字符串" }
                return Md5(ByteString.decodeHex(value))
            }
        }
    }

    // CRC 无效或相互冲突时，只有完整文件的 MD5 可以替代它。
    data class Crc64(val value: ULong?) : FileChecksum()

    companion object {
        fun from(response: Response, wholeBody: Boolean): FileChecksum? {
            if (wholeBody) {
                val digests = response.headers("Content-MD5").map { value ->
                    if (value.isBlank()) null else Md5.fromBase64(value) ?: throw IOException("无效的 Content-MD5")
                }.distinct()
                if (digests.size > 1) throw IOException("响应包含冲突的 Content-MD5")
                digests.singleOrNull()?.let { return it }
            }
            val values = response.headers(OssCrc64.HEADER)
            if (values.isEmpty()) return null
            val crc = values.distinct().singleOrNull()?.takeIf { it.all { c -> c in '0'..'9' } }
            return Crc64(crc?.toULongOrNull())
        }

        fun merge(current: FileChecksum?, incoming: FileChecksum?): FileChecksum? = when {
            incoming == null || current == incoming -> current
            current == null -> incoming
            current is Md5 && incoming is Md5 -> throw ChecksumMismatch("同一版本的整文件 MD5 不一致")
            current is Md5 -> current
            incoming is Md5 -> incoming
            else -> Crc64(null)
        }

        fun matches(file: File, checksum: FileChecksum, job: Job): Boolean =
            try {
                verify(file, null, checksum, job)
                true
            } catch (_: ChecksumMismatch) {
                false
            }

        fun verify(
            file: File, expected: Md5?, remote: FileChecksum?, job: Job, timings: DownloadTimings? = null,
        ): FileChecksum {
            if (expected == null && remote is Crc64) {
                val crc = remote.value ?: throw ChecksumMismatch("整文件 CRC64 无效或不一致")
                OssCrc64.verify(file, crc, job)
                return remote
            }
            val digest = Md5(MD5Utils.digest(file, job, timings))
            if ((expected != null && expected != digest) || (remote is Md5 && remote != digest)) {
                throw ChecksumMismatch("下载文件 MD5 校验失败")
            }
            return digest
        }
    }
}
