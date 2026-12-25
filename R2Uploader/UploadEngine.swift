import Foundation
import UIKit

struct PartRecord: Codable {
    var number: Int
    var etag: String
}

/// Persisted unfinished upload, so killing the app / pausing / losing the
/// network never loses the multipart session: resume re-aligns with
/// ListParts and only sends the missing parts.
struct UploadJob: Codable {
    var key: String
    var fileName: String
    var fileSize: Int64
    var partSize: Int64
    var uploadID: String?
    var completed: [PartRecord]
    var bucket: String
    var accountID: String
    var bookmarkData: Data?
    var createdAt: Date

    var totalParts: Int {
        fileSize == 0 ? 1 : Int((fileSize + partSize - 1) / partSize)
    }
    func sizeOfPart(_ number: Int) -> Int64 {
        let offset = Int64(number - 1) * partSize
        return max(0, min(partSize, fileSize - offset))
    }
}

@MainActor
final class UploadEngine: ObservableObject {
    @Published var job: UploadJob?
    @Published var selectedName: String?
    @Published var selectedSize: Int64 = 0
    @Published var needsReselect = false
    @Published var isUploading = false
    @Published var statusText = ""
    @Published var errorText: String?
    @Published var completedInfo: String?
    @Published var completedKey: String?
    @Published var overwritePrompt: String?

    @Published var sentBytes: Int64 = 0
    @Published var speedBytesPerSec: Double = 0
    @Published var etaSeconds: Double?

    private var selectedURL: URL?
    private var accessingURL: URL?
    private var runTask: Task<Void, Never>?
    private enum StopIntent { case none, pause, cancel }
    private var stopIntent: StopIntent = .none
    private var inFlight: [Int: Int64] = [:]
    private var speedSamples: [(Date, Int64)] = []
    private var pendingConfig: R2Config?
    private var pendingKey: String?

    var totalBytes: Int64 { job?.fileSize ?? selectedSize }
    var doneParts: Int { job?.completed.count ?? 0 }
    var totalParts: Int { job?.totalParts ?? 0 }
    var progress: Double {
        guard totalBytes > 0 else { return completedInfo != nil ? 1 : 0 }
        return min(1, Double(sentBytes) / Double(totalBytes))
    }
    var hasUnfinishedJob: Bool { job != nil && !isUploading }

    init() {
        job = Self.loadJob()
        if let job {
            selectedName = job.fileName
            selectedSize = job.fileSize
            statusText = "有未完成的上传：\(job.fileName)"
            if resolveBookmark() == nil {
                needsReselect = true
                statusText = "有未完成的上传，但原文件已无法自动打开，请重新选择同一文件续传"
            }
            refreshSentBytes()
        }
    }

    // MARK: - File selection

    /// Picker is the AppFiles implementation (`asCopy: true`, multi-select):
    /// the system copies picked files into our sandbox. This app uploads a
    /// single file, so only the first pick is kept and the extra sandbox
    /// copies are deleted right away. The kept copy lives until the upload
    /// completes, the job is cancelled, or a new selection replaces it;
    /// pause/failure keep it for resume. Only copies inside our own sandbox
    /// are ever deleted, never the user's original file.
    func selectFiles(_ urls: [URL]) {
        guard let url = urls.first else { return }
        let extras = Array(urls.dropFirst())
        extras.forEach { Self.deleteSandboxCopy($0) }
        let multiNote = extras.isEmpty ? ""
            : "（多选了 \(urls.count) 个，只传第一个，其余副本已删除）"
        errorText = nil
        completedInfo = nil
        completedKey = nil
        guard let size = Self.fileSize(of: url) else {
            Self.deleteSandboxCopy(url)
            errorText = "读取文件失败：无法获取文件大小，请重新选择"
            return
        }
        if var job {
            // With an unfinished job the picker is a re-select for resume.
            guard url.lastPathComponent == job.fileName, size == job.fileSize else {
                Self.deleteSandboxCopy(url)
                errorText = "所选文件与未完成任务不一致（需要 \(job.fileName)，\(Self.formatBytes(job.fileSize))）。要传新文件请先取消未完成任务。"
                return
            }
            let oldURL = selectedURL
            setSelected(url: url, size: size)
            job.bookmarkData = makeBookmark(url)
            self.job = job
            saveJob()
            needsReselect = false
            statusText = "已重新关联文件，可继续上传" + multiNote
            if let oldURL, oldURL.path != url.path {
                Self.deleteSandboxCopy(oldURL)
            }
            return
        }
        let oldURL = selectedURL
        setSelected(url: url, size: size)
        statusText = "已选择文件" + multiNote
        sentBytes = 0
        speedBytesPerSec = 0
        etaSeconds = nil
        if let oldURL, oldURL.path != url.path {
            Self.deleteSandboxCopy(oldURL)
        }
    }

    static func isSandboxCopy(_ url: URL) -> Bool {
        url.path.hasPrefix(NSHomeDirectory() + "/")
    }

    static func deleteSandboxCopy(_ url: URL) {
        guard isSandboxCopy(url) else { return }
        try? FileManager.default.removeItem(at: url)
    }

    private func setSelected(url: URL, size: Int64) {
        stopAccessing()
        selectedURL = url
        selectedName = url.lastPathComponent
        selectedSize = size
        if url.startAccessingSecurityScopedResource() {
            accessingURL = url
        }
    }

    private func stopAccessing() {
        accessingURL?.stopAccessingSecurityScopedResource()
        accessingURL = nil
    }

    private func makeBookmark(_ url: URL) -> Data? {
        let started = url.startAccessingSecurityScopedResource()
        defer { if started { url.stopAccessingSecurityScopedResource() } }
        return try? url.bookmarkData(options: [],
                                     includingResourceValuesForKeys: nil,
                                     relativeTo: nil)
    }

    @discardableResult
    private func resolveBookmark() -> URL? {
        guard let job, let data = job.bookmarkData else { return nil }
        var stale = false
        guard let url = try? URL(resolvingBookmarkData: data,
                                 options: [.withoutUI],
                                 relativeTo: nil,
                                 bookmarkDataIsStale: &stale),
              Self.fileSize(of: url) == job.fileSize else { return nil }
        setSelected(url: url, size: job.fileSize)
        needsReselect = false
        if stale, var j = self.job {
            j.bookmarkData = makeBookmark(url)
            self.job = j
            saveJob()
        }
        return url
    }

    static func fileSize(of url: URL) -> Int64? {
        let started = url.startAccessingSecurityScopedResource()
        defer { if started { url.stopAccessingSecurityScopedResource() } }
        var isDir: ObjCBool = false
        guard FileManager.default.fileExists(atPath: url.path, isDirectory: &isDir),
              !isDir.boolValue,
              let attrs = try? FileManager.default.attributesOfItem(atPath: url.path),
              let size = attrs[.size] as? NSNumber else { return nil }
        return size.int64Value
    }

    // MARK: - Start / pause / cancel

    func start(config: R2Config) {
        guard !isUploading else { return }
        errorText = nil
        completedInfo = nil
        completedKey = nil
        let config = config.trimmed
        guard config.isComplete else {
            errorText = "请先在设置里填好 Account ID、桶名、Access Key ID 和 Secret Access Key"
            return
        }
        if let job {
            guard job.bucket == config.bucket, job.accountID == config.accountID else {
                errorText = "未完成任务属于桶 \(job.bucket)，与当前配置不一致。改回原配置续传，或取消该任务。"
                return
            }
            if selectedURL == nil { resolveBookmark() }
            guard selectedURL != nil, !needsReselect else {
                needsReselect = true
                errorText = "原文件无法自动打开，请重新选择同一文件（\(job.fileName)）再继续"
                return
            }
            run(config: config)
            return
        }
        guard let name = selectedName, selectedURL != nil else {
            errorText = "请先选择文件"
            return
        }
        let key = config.key(forFileName: name)
        statusText = "检查桶里是否已有同名文件…"
        Task { [weak self] in
            guard let self else { return }
            do {
                let existing = try await R2Client(config: config).headObject(key: key)
                if let existing {
                    self.pendingConfig = config
                    self.pendingKey = key
                    self.overwritePrompt = "桶里已有 \(key)（\(Self.formatBytes(existing))），要覆盖吗？"
                    self.statusText = ""
                } else {
                    self.beginNew(config: config, key: key)
                }
            } catch {
                self.errorText = (error as? R2Error)?.message ?? error.localizedDescription
                self.statusText = ""
            }
        }
    }

    func confirmOverwrite() {
        overwritePrompt = nil
        guard let config = pendingConfig, let key = pendingKey else { return }
        pendingConfig = nil; pendingKey = nil
        beginNew(config: config, key: key)
    }

    func confirmRename() {
        overwritePrompt = nil
        guard let config = pendingConfig, let key = pendingKey else { return }
        pendingConfig = nil; pendingKey = nil
        beginNew(config: config, key: Self.timestampedKey(key))
    }

    func dismissOverwrite() {
        overwritePrompt = nil
        pendingConfig = nil; pendingKey = nil
        statusText = "已取消"
    }

    private static func timestampedKey(_ key: String) -> String {
        let formatter = DateFormatter()
        formatter.locale = Locale(identifier: "en_US_POSIX")
        formatter.dateFormat = "yyyyMMdd-HHmmss"
        let stamp = formatter.string(from: Date())
        let ns = key as NSString
        let ext = ns.pathExtension
        if ext.isEmpty { return "\(key)-\(stamp)" }
        return "\(ns.deletingPathExtension)-\(stamp).\(ext)"
    }

    private func beginNew(config: R2Config, key: String) {
        guard let url = selectedURL, let name = selectedName else { return }
        // At least 16MiB per part, at most 9000 parts (20GiB -> 1280 parts).
        let mib: Int64 = 1024 * 1024
        var partSize = max(16 * mib, (selectedSize + 8999) / 9000)
        partSize = ((partSize + mib - 1) / mib) * mib
        job = UploadJob(key: key, fileName: name, fileSize: selectedSize,
                        partSize: partSize, uploadID: nil, completed: [],
                        bucket: config.bucket, accountID: config.accountID,
                        bookmarkData: makeBookmark(url), createdAt: Date())
        saveJob()
        sentBytes = 0
        run(config: config)
    }

    func pause() {
        guard isUploading else { return }
        stopIntent = .pause
        statusText = "正在暂停…"
        runTask?.cancel()
    }

    func cancelJob(config: R2Config) {
        Task { [weak self] in
            guard let self, self.job != nil else { return }
            if self.isUploading {
                self.stopIntent = .cancel
                self.statusText = "正在取消…"
                self.runTask?.cancel()
                await self.runTask?.value
            }
            self.stopIntent = .none
            // Re-read: the uploadId may have been created while cancelling.
            guard let job = self.job else { return }
            if let uploadID = job.uploadID {
                do {
                    let client = R2Client(config: config.trimmed)
                    try await client.abortMultipartUpload(key: job.key, uploadID: uploadID)
                } catch {
                    self.errorText = "取消服务器分片失败，未完成任务已保留，可再点取消重试："
                        + ((error as? R2Error)?.message ?? error.localizedDescription)
                    return
                }
            }
            self.clearJob()
            self.statusText = "已取消，未完成任务已清除"
        }
    }

    private func clearJob() {
        // Only reached on cancel, after any running upload has stopped.
        let copyURL = selectedURL
        job = nil
        Self.deleteJobFile()
        inFlight = [:]
        sentBytes = 0
        speedBytesPerSec = 0
        etaSeconds = nil
        needsReselect = false
        selectedURL = nil
        selectedName = nil
        selectedSize = 0
        stopAccessing()
        if let copyURL { Self.deleteSandboxCopy(copyURL) }
    }

    // MARK: - Upload execution

    private func run(config: R2Config) {
        stopIntent = .none
        isUploading = true
        UIApplication.shared.isIdleTimerDisabled = true
        runTask = Task { [weak self] in
            await self?.execute(config: config)
        }
    }

    private func execute(config: R2Config) async {
        defer {
            isUploading = false
            UIApplication.shared.isIdleTimerDisabled = false
            runTask = nil
            inFlight = [:]
            refreshSentBytes()
        }
        guard var job, let fileURL = selectedURL else {
            errorText = "文件不可用，请重新选择"
            return
        }
        let client = R2Client(config: config)
        do {
            if job.fileSize == 0 {
                statusText = "上传空文件…"
                try await client.putObject(key: job.key, body: Data())
                try await verify(client: client, job: job)
                finishSuccess(job: job)
                return
            }

            if let uploadID = job.uploadID {
                statusText = "与服务器对齐已传分片…"
                do {
                    let serverParts = try await client.listParts(key: job.key, uploadID: uploadID)
                    job.completed = serverParts
                        .filter { $0.key >= 1 && $0.key <= job.totalParts }
                        .map { PartRecord(number: $0.key, etag: $0.value) }
                        .sorted { $0.number < $1.number }
                    self.job = job
                    saveJob()
                    refreshSentBytes()
                } catch let err as R2Error where err.code == "NoSuchUpload" {
                    statusText = "服务器上的分片会话已失效，重新开始分片上传"
                    job.uploadID = nil
                    job.completed = []
                    self.job = job
                    saveJob()
                    refreshSentBytes()
                }
            }
            if job.uploadID == nil {
                statusText = "创建分片上传…"
                job.uploadID = try await client.createMultipartUpload(key: job.key)
                self.job = job
                saveJob()
            }
            guard let uploadID = job.uploadID else {
                throw R2Error(message: "创建分片上传失败：没有 UploadId")
            }

            let doneNumbers = Set(job.completed.map(\.number))
            let missing = (1...job.totalParts).filter { !doneNumbers.contains($0) }
            statusText = missing.isEmpty ? "分片已全部传完，正在合并…"
                : "上传中（共 \(job.totalParts) 片，并发 4）…"
            speedSamples = [(Date(), sentBytes)]

            if !missing.isEmpty {
                try await uploadMissing(missing, job: job, fileURL: fileURL,
                                        client: client, uploadID: uploadID)
                guard let updated = self.job else { return }
                job = updated
            }

            guard job.completed.count == job.totalParts else {
                throw R2Error(message: "分片未传完（\(job.completed.count)/\(job.totalParts)），已保留进度")
            }
            statusText = "合并分片…"
            do {
                try await client.completeMultipartUpload(
                    key: job.key, uploadID: uploadID,
                    parts: job.completed.map { ($0.number, $0.etag) })
            } catch let err as R2Error where err.code == "NoSuchUpload" {
                // A previous Complete may have succeeded while its response
                // was lost; the object check below decides.
                statusText = "合并会话已结束，核对文件…"
            }
            try await verify(client: client, job: job)
            finishSuccess(job: job)
        } catch {
            switch stopIntent {
            case .pause:
                statusText = "已暂停，进度已保存，可继续上传"
            case .cancel:
                statusText = "正在取消…"
            case .none:
                if Task.isCancelled {
                    statusText = "已暂停，进度已保存，可继续上传"
                } else {
                    errorText = (error as? R2Error)?.message ?? error.localizedDescription
                    statusText = "上传中断，进度已保存，可继续上传"
                }
            }
            saveJob()
        }
    }

    private func verify(client: R2Client, job: UploadJob) async throws {
        statusText = "核对上传结果…"
        guard let size = try await client.headObject(key: job.key) else {
            throw R2Error(message: "核对失败：桶里找不到 \(job.key)")
        }
        guard size == job.fileSize else {
            throw R2Error(message: "核对失败：桶里文件大小 \(Self.formatBytes(size)) 与本地 \(Self.formatBytes(job.fileSize)) 不一致")
        }
    }

    private func finishSuccess(job: UploadJob) {
        let copyURL = selectedURL
        completedKey = job.key
        completedInfo = "上传完成\n桶：\(job.bucket)\nKey：\(job.key)\n大小：\(Self.formatBytes(job.fileSize))"
        statusText = "上传完成，App 内的文件副本已删除"
        sentBytes = job.fileSize
        speedBytesPerSec = 0
        etaSeconds = nil
        self.job = nil
        Self.deleteJobFile()
        selectedURL = nil
        selectedName = nil
        selectedSize = 0
        stopAccessing()
        if let copyURL { Self.deleteSandboxCopy(copyURL) }
    }

    private func uploadMissing(_ missing: [Int], job: UploadJob, fileURL: URL,
                               client: R2Client, uploadID: String) async throws {
        let progressHandler: @Sendable (Int, Int64) -> Void = { [weak self] number, sent in
            Task { @MainActor in self?.updateInFlight(part: number, sent: sent) }
        }
        try await withThrowingTaskGroup(of: (Int, String).self) { group in
            var index = 0
            var running = 0
            while index < missing.count || running > 0 {
                while running < 4, index < missing.count, stopIntent == .none {
                    let number = missing[index]
                    index += 1
                    running += 1
                    let offset = Int64(number - 1) * job.partSize
                    let length = job.sizeOfPart(number)
                    group.addTask {
                        let data = try Self.readPart(fileURL: fileURL, offset: offset, length: length)
                        let etag = try await Self.uploadPartWithRetry(
                            client: client, key: job.key, uploadID: uploadID,
                            number: number, data: data,
                            onProgress: { sent in progressHandler(number, sent) })
                        return (number, etag)
                    }
                }
                if running == 0 { break }
                let (number, etag) = try await group.next()!
                running -= 1
                inFlight[number] = nil
                if var current = self.job,
                   !current.completed.contains(where: { $0.number == number }) {
                    current.completed.append(PartRecord(number: number, etag: etag))
                    current.completed.sort { $0.number < $1.number }
                    self.job = current
                    saveJob()
                }
                refreshSentBytes()
            }
        }
        if stopIntent != .none {
            throw R2Error(message: "已取消")
        }
    }

    private func updateInFlight(part: Int, sent: Int64) {
        guard let job else { return }
        inFlight[part] = min(sent, job.sizeOfPart(part))
        refreshSentBytes()
    }

    private func refreshSentBytes() {
        guard let job else { return }
        let completedBytes = job.completed.reduce(Int64(0)) { $0 + job.sizeOfPart($1.number) }
        sentBytes = min(job.fileSize, completedBytes + inFlight.values.reduce(0, +))
        let now = Date()
        if let last = speedSamples.last, now.timeIntervalSince(last.0) < 0.5 {
            return
        }
        speedSamples.append((now, sentBytes))
        speedSamples.removeAll { now.timeIntervalSince($0.0) > 6 }
        if let first = speedSamples.first, speedSamples.count > 1 {
            let dt = now.timeIntervalSince(first.0)
            if dt > 1 {
                speedBytesPerSec = max(0, Double(sentBytes - first.1) / dt)
                etaSeconds = speedBytesPerSec > 0
                    ? Double(max(0, job.fileSize - sentBytes)) / speedBytesPerSec : nil
            }
        }
    }

    // MARK: - Part IO (off the main actor)

    nonisolated static func readPart(fileURL: URL, offset: Int64, length: Int64) throws -> Data {
        let started = fileURL.startAccessingSecurityScopedResource()
        defer { if started { fileURL.stopAccessingSecurityScopedResource() } }
        guard let handle = try? FileHandle(forReadingFrom: fileURL) else {
            throw R2Error(message: "读取文件失败：无法打开文件（可能已被移动或删除）")
        }
        defer { try? handle.close() }
        try handle.seek(toOffset: UInt64(offset))
        var data = Data()
        data.reserveCapacity(Int(length))
        while Int64(data.count) < length {
            let chunk = handle.readData(ofLength: Int(min(Int64(4 * 1024 * 1024),
                                                           length - Int64(data.count))))
            if chunk.isEmpty { break }
            data.append(chunk)
        }
        guard Int64(data.count) == length else {
            throw R2Error(message: "读取文件失败：第 \(offset) 字节处只读到 \(data.count)/\(length) 字节，文件可能已变化")
        }
        return data
    }

    nonisolated static func uploadPartWithRetry(
        client: R2Client, key: String, uploadID: String, number: Int, data: Data,
        onProgress: @escaping @Sendable (Int64) -> Void) async throws -> String {
        var lastError: R2Error?
        for attempt in 1...5 {
            if Task.isCancelled { throw R2Error(message: "已取消") }
            do {
                // Re-signed every attempt: a fresh date/signature each time.
                var request = client.signedRequest(
                    method: "PUT", key: key,
                    query: [("partNumber", String(number)), ("uploadId", uploadID)],
                    body: data)
                request.timeoutInterval = 600
                let delegate = PartProgressDelegate(onProgress: onProgress)
                let (body, response) = try await URLSession.shared.data(for: request,
                                                                         delegate: delegate)
                guard let http = response as? HTTPURLResponse else {
                    throw R2Error(message: "第 \(number) 片上传失败：无 HTTP 响应")
                }
                if http.statusCode == 200 {
                    guard let etag = http.value(forHTTPHeaderField: "ETag"), !etag.isEmpty else {
                        throw R2Error(message: "第 \(number) 片上传失败：响应没有 ETag")
                    }
                    onProgress(Int64(data.count))
                    return etag
                }
                throw R2Client.errorFrom(status: http.statusCode, body: body,
                                         context: "第 \(number) 片上传")
            } catch let err as R2Error {
                if Task.isCancelled { throw R2Error(message: "已取消") }
                if !err.isRetryable || attempt == 5 { throw err }
                lastError = err
            } catch {
                if Task.isCancelled || (error as? URLError)?.code == .cancelled {
                    throw R2Error(message: "已取消")
                }
                let err = R2Error(message: "第 \(number) 片上传失败：\(error.localizedDescription)")
                if attempt == 5 { throw err }
                lastError = err
            }
            onProgress(0)
            let backoff = UInt64(1 << (attempt - 1)) // 1, 2, 4, 8 seconds
            do {
                try await Task.sleep(nanoseconds: backoff * 1_000_000_000)
            } catch {
                throw R2Error(message: "已取消")
            }
        }
        throw lastError ?? R2Error(message: "第 \(number) 片上传失败")
    }

    // MARK: - Job persistence

    private static var jobFileURL: URL {
        let base = FileManager.default.urls(for: .applicationSupportDirectory,
                                            in: .userDomainMask).first!
        let dir = base.appendingPathComponent("R2Uploader", isDirectory: true)
        try? FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        return dir.appendingPathComponent("job.json")
    }

    private func saveJob() {
        guard let job else { return }
        if let data = try? JSONEncoder().encode(job) {
            try? data.write(to: Self.jobFileURL, options: .atomic)
        }
    }

    private static func loadJob() -> UploadJob? {
        guard let data = try? Data(contentsOf: jobFileURL) else { return nil }
        return try? JSONDecoder().decode(UploadJob.self, from: data)
    }

    private static func deleteJobFile() {
        try? FileManager.default.removeItem(at: jobFileURL)
    }

    static func formatBytes(_ bytes: Int64) -> String {
        ByteCountFormatter.string(fromByteCount: bytes, countStyle: .file)
    }

    static func formatDuration(_ seconds: Double) -> String {
        let total = Int(seconds.rounded())
        if total < 60 { return "\(total) 秒" }
        if total < 3600 { return "\(total / 60) 分 \(total % 60) 秒" }
        return "\(total / 3600) 小时 \((total % 3600) / 60) 分"
    }
}
