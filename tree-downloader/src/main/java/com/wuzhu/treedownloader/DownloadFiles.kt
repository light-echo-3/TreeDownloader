package com.wuzhu.treedownloader

import com.wuzhu.treedownloader.utils.FilePathUtils
import java.io.File
import java.io.IOException

/** 下载和外部清理共用进程级文件占用机制，覆盖目标文件及其附属文件。 */
internal class DownloadFiles(path: String, md5: String?) {
    val target = File(path).canonicalFile
    val temp = File(FilePathUtils.getTempFileName(target.path, md5))
    private val checkpoint = DownloadSegments.checkpoint(temp)
    private val staging = File(checkpoint.path + ".new")
    init {
        require(target.parentFile != null && target.path.split(File.separatorChar).none { it.equals(FilePathUtils.WORK_DIR, ignoreCase = true) }) {
            "目标文件不能位于下载器保留目录内：$path"
        }
    }

    // 即使调用方传入不同的 MD5，也按同一目标路径判断文件是否被占用。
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
        val inUse = mutableSetOf<File>()
    }
}
