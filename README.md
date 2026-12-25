# R2上传 (R2Uploader)

独立的 iOS App：把单个文件直传到一个 Cloudflare R2 桶，支持 20GB 以上大文件。

- 只配一个桶：Account ID / 桶名 / Access Key ID / Secret Access Key / 可选目录 prefix，存本机钥匙串。没有列桶、切桶、列文件、删文件功能。
- 直连 R2 S3 API 分片上传（CreateMultipartUpload / UploadPart / CompleteMultipartUpload / AbortMultipartUpload / ListParts），不经任何 Worker 中转。新任务分片按文件大小分档（≥4GiB 用 64MiB/片、≥1GiB 用 32MiB/片、其余至少 16MiB），总片数不超过 9000，并发 8 片，每片失败自动重试 5 次。
- 选文件用与文件分发相同的选择器（asCopy: true、多选、命令式呈现，真机验证过）：系统先把文件复制进 App 沙盒（大文件需要足够剩余空间、复制需要时间），只传选中的第一个，其余副本立即删除；副本在未完成任务期间保留供续传，上传完成/取消/换文件时自动删除。暂停/被杀/断网后可断点续传（ListParts 对齐），取消会 Abort 服务器分片会话。
- SigV4 手写实现（CryptoKit），region=auto，path-style，中文文件名正确编码。离线对照脚本见仓库 tools/sigv4_check.py（本地副本）。

用法：Cloudflare 面板 → R2 → 管理 R2 API 令牌，建一个 Object Read & Write 且只限目标桶的令牌，把 Access Key ID / Secret Access Key 填进 App 设置，测试连接通过后选文件上传。

后台上传：分片走 background URLSession（每片先流式切片到临时文件并增量算 SHA256，再 uploadTask(fromFile:) 入队），锁屏/切后台继续传，系统会唤醒 App 续排下一片并完成合并，传完/失败发本地通知。手动从后台划掉 App 会被系统取消任务，进度保留，回来点继续断点续传。

构建：GitHub Actions（macos-latest + XcodeGen）产出未签名 IPA，自行签名侧载。iOS 17+，bundle id com.sry.r2uploader。

1.4：源文件副本搬到 Application Support/R2Uploader/source 并设 completeUntilFirstUserAuthentication（分片临时文件、job.json 同），修复锁屏后台续排分片时打不开源文件中断；prepare 失败自动重试 3 次。

1.5：并发 4→8（新 background session identifier v2 让连接数生效，旧 session 只排空/认领 1.4 遗留任务，已有任务进度与分片大小不变、续传以 8 并发补缺片）；新任务大文件分片加大（≥4GiB 64MiB/片、≥1GiB 32MiB/片）。

1.6：准备分片并发限 2（上传并发仍 8）、准备+入队用后台 assertion 包住；一片准备失败只延后该片（退避重试、其他分片继续），连续 12 次才停；准备错误第一次就完整显示（阶段+domain/code+剩余空间）并持久化；沙盒副本去掉 security-scoped 并发 start/stop；上传活跃期间不搬源文件；目录保护确保只做一次；默认数据保护 entitlement 设为 completeUntilFirstUserAuthentication，界面诊断行读回实际保护等级。
