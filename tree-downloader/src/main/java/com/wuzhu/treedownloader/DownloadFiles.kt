package com.wuzhu.treedownloader

import okio.ByteString
import java.io.File
import java.io.IOException

/** 下载和外部清理共用进程级文件占用机制，覆盖目标文件及其附属文件。 */
internal class DownloadFiles(path: String) {
    val target = File(path).canonicalFile

    init {
        require(target.parentFile != null && target.path.split(File.separatorChar).none { it.equals(WORK_DIR, ignoreCase = true) }) {
            "目标文件不能位于下载器保留目录内：$path"
        }
    }

    // 保留文件名末尾的空字符，确保已有断点仍能按原路径找到。
    val temp = File(target.parentFile, WORK_DIR)
        .resolve(ByteString.encodeUtf8(target.name + '\u0000').sha256().hex())
    private val checkpoint = DownloadSegments.checkpoint(temp)
    private val staging = File(checkpoint.path + ".new")

    fun reserve(): Boolean = synchronized(inUse) { inUse.add(target) }

    fun checkWorkPaths() {
        for (file in listOf(temp, checkpoint, staging)) {
            if (file.canonicalFile != file) throw IOException("下载工作路径不能是符号链接：$file")
        }
    }

    fun release() = synchronized(inUse) { inUse.remove(target) }

    fun deletePartial(): Boolean {
        if (PublishedFile.read(temp) == null) DownloadSegments.discard(temp)
        if (staging.exists() && !staging.delete()) throw IOException("无法删除断点暂存文件")
        return temp.delete()
    }

    private companion object {
        const val WORK_DIR = ".treedownloader"
        val inUse = mutableSetOf<File>()
    }
}
