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
    data class Md5(val base64: String) : FileChecksum()
    // CRC 无效或相互冲突时，只有完整文件的 MD5 可以替代它。
    data class Crc64(val value: ULong?) : FileChecksum()

    companion object {
        fun from(response: Response, wholeBody: Boolean): FileChecksum? {
            if (wholeBody) {
                val digests = response.headers("Content-MD5").distinct()
                if (digests.size > 1) throw IOException("响应包含冲突的 Content-MD5")
                digests.singleOrNull()?.takeIf { it.isNotBlank() }?.let { return Md5(it) }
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

        fun matches(file: File, expectedMd5: String?, checksum: FileChecksum?, job: Job): Boolean =
            try {
                verify(file, expectedMd5, checksum, job)
                true
            } catch (_: ChecksumMismatch) {
                false
            }

        fun verify(file: File, expectedMd5: String?, remote: FileChecksum?, job: Job): FileChecksum {
            if (!expectedMd5.isNullOrBlank() || remote is Md5 || remote == null) {
                val digest = MD5Utils.digest(file, job)
                val actual = digest.hex()
                if ((!expectedMd5.isNullOrBlank() && !expectedMd5.equals(actual, ignoreCase = true)) ||
                    (remote is Md5 && ByteString.decodeBase64(remote.base64)?.hex() != actual)) {
                    throw ChecksumMismatch("下载文件 MD5 校验失败")
                }
                return Md5(digest.base64())
            }
            val crc = (remote as Crc64).value ?: throw ChecksumMismatch("整文件 CRC64 无效或不一致")
            OssCrc64.verify(file, crc, job)
            return remote
        }
    }
}
