# TreeDownloader

基于 Kotlin 协程和 OkHttp 的 Android 下载库，支持 HTTP 断点续传、MD5 校验、自定义请求头和嵌套下载组。

## Android Demo

打开示例应用，点击 **下载文件夹**，即可下载 `oss://tietie-static-res/games/game/test/` 的示例清单。每个子目录对应一个下载组，每个文件对应一个任务。页面显示总进度和实际保存路径，支持暂停、继续和重试。默认保存到应用专属的 `Download/games/game/test/` 目录。

该前缀的对象支持公开读取，列目录需要授权。APK 内置 `app/src/main/assets/game-test.json`，可直接运行。OSS 内容变更后，在本机配置具备列目录和读取对象权限的 `OSS_ACCESS_KEY_ID`、`OSS_ACCESS_KEY_SECRET`（临时凭据另设 `OSS_SESSION_TOKEN`），用安装了 `oss2` 的 Python 运行 `python3 app/scripts/refresh_game_test.py`，再构建 Demo。

首次建立 Demo 下载树时，页面向 OSS 的 `gameList.json` 并发发送 `min(需要联网的文件数, 根组并发上限, 3)` 个 `HEAD` 请求。清单固定发布时的整文件 MD5。本地文件存在、大小符合清单且有预期 MD5 时，不计入预热数；启动时仍读取文件计算 MD5，校验失败就重新下载。所有文件均可本地校验时跳过预热，点击下载无需等待预热完成。对照测试可以传入 `--ei ossWarmupCount 1` 降低上限，或用 `--ez ossWarmup false` 关闭预热。

用 `adb logcat -s OssTiming:I` 查看首批 4 个请求。`req=0` 表示预热，`conn` 是进程内的连接编号，`connects` 是本次调用触发建连的次数，`protocol` 是协商的协议。`event=body` 在应用首次读到响应体字节时记录，`clickMs` 和 `callMs` 分别从点击和 OkHttp 调用开始计时。

Pixel 7（Android 16、Wi-Fi）各 6 轮实测均为 HTTP/1.1。每轮使用新进程和空下载目录，预热组在 HEAD 完成后点击。点击到首个响应体字节的中位数从 331 ms 降至 120 ms；首批 4 个请求中，预热组每轮复用 1 条连接、新建 3 条。详见[逐请求数据](app/benchmarks/oss-first-byte-pixel7.csv)。

同机另做 1 条与 3 条预热的交错对照，各 8 轮，均为 HTTP/1.1。点击到首个响应体字节的中位数分别为 103 和 97.5 ms，首批 4 个请求全部读到首字节分别为 395.5 和 295 ms。两组各有 32 个下载请求，分别有 8 个和 26 个使用了预热连接。详见[逐请求数据](app/benchmarks/oss-prewarm-1-vs-3-pixel7.csv)。

## SDK 连接预热

`group.warmUp(url, networkFiles)` 异步向指定资源发送 HEAD，返回可取消的 `Job`。业务方在预计即将下载时调用，传入同一来源下本次需要联网的文件数。SDK 使用该组的请求头、下载客户端和根组并发许可，最多预热 3 条，可用 `limit` 进一步调低。实际连接数取决于协商协议和连接复用情况。

同组再次预热会替换上一批；调用该组的 `start()`、`stop()` 或 `destroy()` 会取消其未完成的预热。已建立且空闲的连接可由后续下载复用。

## 下载树

通过 `DownloadConfig(maxConcurrentRequests = 4)` 设置整棵树的并发上限。需要自定义 HTTP 客户端时，在注册根组前设置 `Downloader.client = client`。按同一个 key 查找或启动已有根组时，保留原有配置和客户端。

使用 `Downloader.findDownloadGroup(key)` 查询已注册的根组，未找到时返回 `null`。判断根组是否存在可用 `Downloader.findDownloadGroup(key) != null`。

```kotlin
val config = DownloadConfig(segmentSizeBytes = 8L * 1024 * 1024, maxConcurrentRequests = 4)
val root = Downloader.findOrCreateDownloadGroup("assets", config)
lifecycleScope.launch {
    root.buildTree {
        val images = addGroup("images")
        val icons = images.addGroup("icons")
        icons.addTask(url, File(filesDir, "icon.png").path)
    }
    root.start()
    repeatOnLifecycle(Lifecycle.State.STARTED) {
        root.snapshot.collect { value ->
            renderProgress(value.downloadedBytes, value.totalBytes, value.progressPercent)
        }
    }
}
```

`buildTree` 在 `Dispatchers.IO` 上执行整个代码块并返回结果。直接调用 `addGroup()` 和 `addTask()` 时，它们在当前线程同步执行。

清单提供文件大小时，可用 `group.addTask(url, path, md5, expectedSize = size)` 或 `DownloadTask(url, path, md5, expectedSize = size)` 指定整文件字节数（允许为零）。大小不符时跳过旧文件 MD5 和缓存复验。大小相符仍须校验内容。远端声明的文件大小与清单不符时，在覆盖断点前终止下载；未声明长度时按实收字节校验。

未传 `expectedSize` 时，若本次传入的 MD5 与同一目标路径的完成记录一致，下载器会用记录中的大小筛选本地文件。大小不同则跳过旧文件的 MD5 计算，大小相同仍校验 MD5。记录缺失、不可读或摘要不匹配时，直接按本次传入的 MD5 校验。历史大小仅用于本地筛选。

任务和分组都实现 `INode`。通过 `parent` 和 `children` 遍历树，通过 `snapshot` 观察状态和字节数。分组累加子树中的文件大小和已下载字节数。任一文件的总大小未知时，总大小和百分比均为 `null`。空分组的大小为零，状态为 `Idle`，不影响其他文件的完成判定。

分组按直接子节点的变化增量汇总状态和字节数。任务和祖先快照在同一次加锁期间更新，释放树锁后才通知观察者。收到任务的 `Completed` 时，下载器已释放文件占用，调用方可销毁旧任务并立即为同一路径建新任务。

分组中有任务运行或排队时，分别优先报告 `Running`、`Queued`。其余情况依次报告失败（含异常）、暂停、尚未启动或全部完成。

`root.start()` 启动整棵树。分组在启动或暂停时一次确定本轮任务范围。启动时已在执行的任务继续运行，途中新增的任务按所在组的状态自动排队或保持空闲。本轮尚未处理的任务若已手动启动，父组不会再次启动它。所有后代共享根组的并发上限。`images.stop()` 只暂停该子树，保留临时文件；`images.start()` 恢复下载。`images.destroy()` 将子树从父组移除。使用完根组后，调用 `Downloader.destroyGroup("assets")` 清理注册项并取消下载。

**父组命令优先。** 分组的 `start()` 和 `stop()` 递归作用于所有后代，启动时也会恢复之前手动暂停的子组和任务。遍历期间，同步回调对后代发出的反向命令会被忽略。此时调用被父组暂停的任务的 `start()` 会返回已取消的 `Job`。父组方法返回后，子组和任务可独立操作。对正在执行命令的分组本身发出反向命令可以中断遍历，`destroy()` 始终生效。

## 分块与续传

响应中的 `Content-Length` 无效或冲突时，任务失败并保留原目标文件。HTTP 304 声明的长度与本地完成记录不一致时，重新请求完整文件。

每个任务始终对应一个文件。默认单块下载时，若没有临时文件和需要远端确认的本地缓存，直接请求 `Range: bytes=0-`。即使旧完成记录仍在，目标文件已删除或未通过清单校验时也可直接下载。响应覆盖整个文件并带强 ETag 时，同一次 GET 建立断点并传输正文；服务端返回 200 时直接顺序下载。显式分块、已有临时文件或需确认缓存时，用 `Range: bytes=0-0` 探测资源。支持字节范围、已知总长度且带强 ETag 时，根据目标块大小向上取整得到块数，再把文件均分为连续区间。每次分块请求携带 `If-Range`，探测、分块和顺序请求都占用根组的并发许可。

不限速时，每个请求合并短读，每批最多写入 64 KiB。顺序下载首包立即写出，后续读取时若距上次写入已达 100 ms，也会写出未满的批次。Android 8.0 及以上通过单路径检查判断断点是否缺失，避免逐文件扫描同目录的其他记录。

根组及其后代共享创建时的 `DownloadConfig`。独立任务可通过 `DownloadTask(url, path, config = config)` 配置。默认每个文件使用 **1 个数据块**。支持 Range 和强 ETag 时，单块也会定期保存断点。整棵树共享 **8 个 HTTP 请求**的并发上限，不同文件可以同时下载。显式设置 `segmentSizeBytes`（如 `DownloadConfig(segmentSizeBytes = 4L * 1024 * 1024)`）即可为较大的文件启用分块下载。恢复已有断点时沿用已保存的区间，新并发限制立即生效。极端参数下，单个断点最多保存 65,536 个区间，超过时自动增大实际块长。

**下载限速**可通过 `DownloadConfig(maxBytesPerSecond = 5L * 1024 * 1024)` 设置为 **5 MiB/s**。同一根组下的所有文件和分块共享这个额度，独立任务可单独配置。单位是字节/秒，默认 `null` 表示不限速。限速作用于文件响应体的持续读取，不计 HTTP 头、连接预热和本地文件校验。

精简后的 Demo 清单包含 6 个文件（127.01 MiB）。在 Pixel 7（Android 16、Wi-Fi）上固定 8 并发，关闭连接预热，使用空目录冷下载，计时到校验发布完成。7 档块大小共测 24 轮，按每档最后 3 轮取中位数。512 KiB 耗时 58.065 秒，比最快的 128 KiB 慢 0.016 秒，每轮请求数从 1,027 降到 264。4 MiB 对照组耗时 58.521 秒，每轮 42 个请求。见[精简清单逐轮数据](app/benchmarks/oss-small-ranges-6-files-pixel7.csv)。

此前在同机对原清单做过冷下载测试。先用 4 个文件筛选 12 种配置，再用全部 18 个文件（343.18 MiB）对入围配置各测 3 次。每轮使用新的 HTTP 客户端和空下载目录，关闭连接预热，从启动根组计时到所有文件校验发布。完整清单中位数为 4 MiB / 8 并发 154.09 秒、16 MiB / 4 并发 154.78 秒、8 MiB / 4 并发 155.00 秒。每轮分别发出 115、53、74 个 HTTP 请求。原策略（最多 3 块、4 并发）的三轮中位数为 155.39 秒，每轮 70 个请求。见[逐轮数据](app/benchmarks/oss-download-config-pixel7.csv)。

Pixel 7 在同一 Wi-Fi 下关闭预热和限速，各测两轮，耗时从启动计到发布。8 个并发小文件任务分别将同一份 674 B JSON 下载到不同目标，GET 从 16 次降到 8 次，平均耗时从 596 ms 降到 326 ms。33.78 MiB ZIP 单块首次下载从 2 次 GET 降到 1 次，总耗时分别为 15.92 秒和 15.85 秒；按 512 KiB 分块时，数据与记录同步次数之和平均从 486 次降到 166 次。强杀续传各测一次，计数包含应用已读、尚未提交的正文。见[逐轮数据](app/benchmarks/oss-cold-checkpoints-pixel7.csv)。

临时文件和断点存放在目标文件所在目录的 `.treedownloader/` 保留目录。业务文件不能放入该目录。规范路径相同的目标文件共用一份临时文件和一份 `.ranges` 记录，修改预期 MD5 不会改变存储路径。下载时记录已落盘的区间，整文件校验并成功发布后，原子替换为完成记录，保存最终 URL、强 ETag（如有）、文件大小和整文件摘要。请求头由调用方每次提供。旧格式断点会在下次下载时重建。

每个文件共用一个临时数据文件和一份 `.ranges` 记录。断点初始化结束后，排队和等待首批数据期间不持有数据文件句柄。第一个准备写入的分块先打开共享同步句柄并启动提交协程。每个分块在首次写入时打开独立句柄，写入互不重叠的区间，分别维护偏移量和 CRC32。

提交协程**每隔 300 ms 检查新写入**，分块完成时立即请求提交，相邻请求可合并。暂停和收尾时等待写入结束并提交剩余进度，不再按字节数触发同步。

提交者先保存各分块的偏移量与 CRC32 快照，再同步数据文件并原子替换断点记录。同步期间其他分块仍可继续写入，新增字节留待下一次提交。进度只计算提交成功的字节。同步或记录写入失败时，任务报告失败并保留上一次有效断点。需要等待暂停落盘时，在 `stop()` 后对启动时返回的任务 Job 调用 `join()`。

恢复时重新确认资源版本，并读取各区间的已提交内容校验 CRC32。校验不符的区间从头下载，其他区间继续续传。服务端忽略 Range 时使用完整响应；下载中发现版本或区间不一致时，先取消并等待旧请求退出，确认完整响应可用后再从头顺序下载。分块响应中途断流会保留已提交的区间。

发布目标文件前会检查完整长度，并校验调用方提供的 MD5，以及覆盖整个文件的响应携带的 `Content-MD5`（包括完整范围的 HTTP 206）。通过 `addTask(..., md5 = expectedMd5)` 传入 32 位十六进制摘要，大小写均可。响应头和本地记录中的 Base64 摘要按解码后的字节比较，省略末尾的 `==` 不影响缓存复用或断点续传。

读取文件计算 MD5 失败时保留临时文件和断点，可重试校验。仅当两种整文件 MD5 均未提供且 OSS 响应带有 `x-oss-hash-crc64ecma` 时，才会对组装完成的临时文件计算整文件 CRC64。Logcat 标签 `TreeDownloader` 中的 `md5ComputeMs` 和 `crc64ComputeMs` 分别以毫秒统计 MD5 和 CRC64 运算耗时，排除网络传输和文件读取。

同一进程内，独立任务和各根组共用文件占用检查。并发写入同一目标或其临时文件的任务会进入失败状态，可在写入结束后重试。调用 `Downloader.deleteTempFile(localFile)` 清理临时文件时，只需传入目标文件路径。文件被占用时返回 `false`。直接调用已注册根组的 `destroy()` 会同步注销该实例。

### 查看下载耗时

设置 `DownloadConfig(logTimings = true)`，在 Logcat 的 `TreeDownloader` 标签下筛选 `Timing file=`。默认关闭。每次执行结束输出一行，`totalMs` 包含排队和收尾。分块下载的各项耗时单位为毫秒。

- `probeMs` 为成功的单字节探测请求耗时，`prepareMs` 为创建或恢复断点耗时。直接下载没有单字节探测。
- `transferMs` 为分块工作协程的实际经过时间，含请求等待和写入。`finalFlushWaitMs` 为所有分块退出后等待断点提交者收尾的时间。
- `responseReadMs` 累计各分块读取响应体的耗时，包含确认响应结束的等待。`writeMs`、`crc32Ms` 分别累计写入数据和更新 CRC32 的耗时。
- `dataSyncMs`、`checkpointSaveMs` 分别累计同步数据和保存断点的耗时，包含创建初始断点时的操作。`writes`、`syncs`、`saves` 为对应操作次数。各项累计耗时可能重叠，不能与准备、传输或收尾耗时相加。
- `verifyMs` 为发布前的整文件校验耗时，使用 MD5 时包含 `md5ReadMs` 和 `md5ComputeMs`。`publishMs` 包括重命名和保存完成记录。未执行的阶段记为 0。

### 查看下载记录

用浏览器打开本地的 [`.ranges` 查看器](tools/RangesViewer.html)，将目标文件同级 `.treedownloader/` 目录中的 `.ranges` 文件拖入页面。查看器离线解析续传断点（`RXS3`）和完成记录（`RXP1`），支持查看分块进度、校验值和导出 JSON。分享记录前请检查 URL 中是否包含凭据。

## 单任务下载

```kotlin
val task = DownloadTask(url, File(filesDir, "asset.zip").path)
lifecycleScope.launch {
    task.download()
    when (val state = task.getState()) {
        NodeState.Completed -> openFile(task.localFileName)
        is NodeState.Failed -> showError(state.cause)
        else -> Unit
    }
}
```

`download()` 挂起等待任务结束。下载 Job 由任务持有。多个协程可同时调用 `download()` 或订阅 `snapshot`；取消等待或订阅只影响该调用方。用 `task.stop()` 显式暂停，重复暂停无副作用。`task.start()` 对排队中或运行中的任务返回同一个 Job。进程重启后也可复用已发布文件。若本次提供预期 MD5，本地文件校验匹配即可离线完成。否则使用本次请求头探测最终 URL 和远端版本，凭强 ETag 或整文件摘要确认内容，再复验本地文件。缺少可确认的版本时重新下载；网络请求失败可重试。文件校验并成功替换目标文件后，即使完成记录写入失败，任务仍为 `Completed`。缺少完成记录时，下次会重新验证或下载。

## 开发原则

**逻辑简单、代码健壮、架构合理。**

- 正确性优先，选择满足业务需求的最简单方案。
- 职责清晰，状态唯一，行为可预测。
- 优先通过合理的数据结构简化业务逻辑。
- 考虑边界条件、异常处理、并发安全和资源释放。
- 避免过度设计，不为假设中的需求提前抽象。
- 解决根因，避免叠加补丁。
- 修改后必须验证，修复 Bug 必须补充回归测试。

当实现需要不断增加状态、标记、锁或特殊分支时，优先重新审视业务语义、数据结构和职责划分。
