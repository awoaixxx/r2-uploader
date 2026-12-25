# R2上传 (R2Uploader)

独立的 iOS App：把单个文件直传到一个 Cloudflare R2 桶，支持 20GB 以上大文件。

- 只配一个桶：Account ID / 桶名 / Access Key ID / Secret Access Key / 可选目录 prefix，存本机钥匙串。没有列桶、切桶、列文件、删文件功能。
- 直连 R2 S3 API 分片上传（CreateMultipartUpload / UploadPart / CompleteMultipartUpload / AbortMultipartUpload / ListParts），不经任何 Worker 中转。分片至少 16MiB、总片数不超过 9000，并发 4 片，每片失败自动重试 5 次。
- 选文件不复制进沙盒（asCopy: false），按偏移分片读取；暂停/被杀/断网后可断点续传（ListParts 对齐），取消会 Abort 服务器分片会话。
- SigV4 手写实现（CryptoKit），region=auto，path-style，中文文件名正确编码。离线对照脚本见仓库 tools/sigv4_check.py（本地副本）。

用法：Cloudflare 面板 → R2 → 管理 R2 API 令牌，建一个 Object Read & Write 且只限目标桶的令牌，把 Access Key ID / Secret Access Key 填进 App 设置，测试连接通过后选文件上传。上传时保持 App 前台。

构建：GitHub Actions（macos-latest + XcodeGen）产出未签名 IPA，自行签名侧载。iOS 17+，bundle id com.sry.r2uploader。
