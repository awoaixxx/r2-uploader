import Foundation
import UIKit
import Combine
import UserNotifications

struct PartRecord: Codable, Equatable {
    var number: Int
    var etag: String
}

/// Persisted unfinished upload job. Allows resuming across pauses, network
/// drops, app kills, and background relaunches by re-aligning with ListParts.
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
    var attempts: [String: Int]?
    var generation: Int?
    var halted: Bool?

    var totalParts: Int {
        fileSize == 0 ? 1 : Int((fileSize + partSize - 1) / partSize)
    }

    func sizeOfPart(_ number: Int) -> Int64 {
        let offset = Int64(number - 1) * partSize
        return max(0, min(partSize, fileSize - offset))
    }
}

/// Parsed task metadata stored in `URLSessionTask.taskDescription`.
struct PartTaskMeta {
    var part: Int
    var generation: Int
    var attempt: Int

    var description: String {
        "part:\(part):\(generation):\(attempt)"
    }

    static func parse(_ text: String?) -> PartTaskMeta? {
        guard let text else { return nil }
        let fields = text.split(separator: ":")
        guard fields.count == 4, fields[0] == "part",
              let part = Int(fields[1]),
              let generation = Int(fields[2]),
              let attempt = Int(fields[3])
        else { return nil }
        return PartTaskMeta(part: part, generation: generation, attempt: attempt)
    }
}

/// Delegate for the single background URLSession.
/// Callbacks execute on a serial OperationQueue and hop to the MainActor.
final class BackgroundSessionDelegate: NSObject, URLSessionDataDelegate, @unchecked Sendable {
    var onProgress: (@Sendable (PartTaskMeta, Int64) -> Void)?
    var onComplete: (@Sendable (PartTaskMeta, Int?, String?, Data, Error?) -> Void)?
    var onFinishEvents: (@Sendable (String) -> Void)?

    private let lock = NSLock()
    private var bodies: [Int: Data] = [:]
    private var lastReported: [Int: Int64] = [:]

    func urlSession(
        _ session: URLSession,
        task: URLSessionTask,
        didSendBodyData bytesSent: Int64,
        totalBytesSent: Int64,
        totalBytesExpectedToSend: Int64
    ) {
        guard let meta = PartTaskMeta.parse(task.taskDescription) else { return }
        lock.lock()
        let last = lastReported[task.taskIdentifier] ?? 0
        let shouldReport = (totalBytesSent - last >= 512 * 1024)
            || totalBytesSent == totalBytesExpectedToSend
        if shouldReport {
            lastReported[task.taskIdentifier] = totalBytesSent
        }
        lock.unlock()
        if shouldReport {
            onProgress?(meta, totalBytesSent)
        }
    }

    func urlSession(
        _ session: URLSession,
        dataTask: URLSessionDataTask,
        didReceive data: Data
    ) {
        lock.lock()
        // Cap accumulated XML error body to 64 KiB for safety.
        let current = bodies[dataTask.taskIdentifier] ?? Data()
        if current.count < 64 * 1024 {
            var updated = current
            updated.append(data)
            bodies[dataTask.taskIdentifier] = updated
        }
        lock.unlock()
    }

    func urlSession(
        _ session: URLSession,
        task: URLSessionTask,
        didCompleteWithError error: Error?
    ) {
        lock.lock()
        let body = bodies.removeValue(forKey: task.taskIdentifier) ?? Data()
        lastReported.removeValue(forKey: task.taskIdentifier)
        lock.unlock()
        guard let meta = PartTaskMeta.parse(task.taskDescription) else { return }
        let http = task.response as? HTTPURLResponse
        onComplete?(
            meta,
            http?.statusCode,
            http?.value(forHTTPHeaderField: "ETag"),
            body,
            error
        )
    }

    func urlSessionDidFinishEvents(forBackgroundURLSession session: URLSession) {
        if let id = session.configuration.identifier {
            onFinishEvents?(id)
        }
    }
}

/// Refactored, stability-first multipart upload engine for Cloudflare R2.
///
/// Key guarantees:
/// - Single background URLSession (`v3`), 3 concurrent parts, 120s per-request timeout.
/// - `UNSIGNED-PAYLOAD` over HTTPS: fast 2 MiB streaming slice with `autoreleasepool`.
/// - Unique temp file per `(generation, part, attempt)` so late callbacks never clobber retries.
/// - Ref-counted `beginBackgroundTask` assertions protecting slicing, retry backoff,
///   control-plane alignment, and final Complete/Verify in background wakes.
/// - Per-identifier `backgroundCompletionHandlers` so handlers are never overwritten.
/// - Independent per-part retries (up to 8 attempts, capped exponential backoff) with
///   fresh SigV4 signing on every attempt; one transient failure never kills healthy parts.
@MainActor
final class UploadEngine: ObservableObject {
    static let shared = UploadEngine()

    static let backgroundSessionID = "com.sry.r2uploader.bg.v3"
    private static let maxConcurrentParts = 3
    private static let maxPartAttempts = 8
    private static let maxPrepareAttempts = 4
    private static let sliceChunkBytes = 2 * 1024 * 1024 // 2 MiB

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

    private struct ActivePart {
        var generation: Int
        var attempt: Int
        var task: URLSessionUploadTask?
        var retryTask: Task<Void, Never>?
        var sentBytes: Int64 = 0
    }

    private enum StopIntent { case none, pause, cancel }
    private enum ClaimReason { case coldLaunch, foregroundReturn, backgroundWake }

    private var selectedURL: URL?
    private var accessingURL: URL?
    private var runTask: Task<Void, Never>?
    private var completeTask: Task<Void, Never>?
    private var completing = false
    private var stopIntent: StopIntent = .none

    private var pendingConfig: R2Config?
    private var pendingKey: String?

    private var bgSession: URLSession?
    private var bgDelegate: BackgroundSessionDelegate?
    private var activeParts: [Int: ActivePart] = [:]
    private var didClaimTasks = false
    private var pendingFill = false
    private var backgroundWakePending = false
    private var backgroundCompletionHandlers: [String: () -> Void] = [:]

    private var assertionID: UIBackgroundTaskIdentifier = .invalid
    private var assertionCount = 0

    private var speedSamples: [(Date, Int64)] = []

    var totalBytes: Int64 { job?.fileSize ?? selectedSize }
    var doneParts: Int { job?.completed.count ?? 0 }
    var totalParts: Int { job?.totalParts ?? 0 }
    var progress: Double {
        guard totalBytes > 0 else { return completedInfo != nil ? 1 : 0 }
        return min(1, Double(sentBytes) / Double(totalBytes))
    }
    var hasUnfinishedJob: Bool { job != nil && !isUploading }
    private var currentGeneration: Int { job?.generation ?? 0 }

    init() {
        job = Self.loadJob()
        if let job {
            selectedName = job.fileName
            selectedSize = job.fileSize
            statusText = "有未完成的上传：\(job.fileName)"
            if resolveBookmark() == nil {
                needsReselect = true
                statusText = "有未完成的上传，但原文件无法自动打开，请重新选择同一文件续传"
            }
            refreshSentBytes(force: true)
        }
        ensureBackgroundSession()
        claimTasks(reason: .coldLaunch)
    }

    // MARK: - Background assertions (ref-counted)

    private func retainBackgroundAssertion() {
        assertionCount += 1
        guard assertionID == .invalid else { return }
        assertionID = UIApplication.shared.beginBackgroundTask(
            withName: "com.sry.r2uploader.work"
        ) { [weak self] in
            Task { @MainActor in
                self?.forceEndBackgroundAssertion()
            }
        }
    }

    private func releaseBackgroundAssertion() {
        guard assertionCount > 0 else { return }
        assertionCount -= 1
        if assertionCount == 0 {
            forceEndBackgroundAssertion()
        }
    }

    private func forceEndBackgroundAssertion() {
        assertionCount = 0
        if assertionID != .invalid {
            UIApplication.shared.endBackgroundTask(assertionID)
            assertionID = .invalid
        }
    }

    // MARK: - Background session setup

    func ensureBackgroundSession() {
        guard bgSession == nil else { return }
        let config = URLSessionConfiguration.background(withIdentifier: Self.backgroundSessionID)
        config.sessionSendsLaunchEvents = true
        config.isDiscretionary = false
        config.waitsForConnectivity = true
        config.timeoutIntervalForRequest = 120
        config.timeoutIntervalForResource = 24 * 3600
        config.httpMaximumConnectionsPerHost = Self.maxConcurrentParts

        let delegate = BackgroundSessionDelegate()
        delegate.onProgress = { [weak self] meta, sent in
            Task { @MainActor in
                self?.handlePartProgress(meta: meta, sent: sent)
            }
        }
        delegate.onComplete = { [weak self] meta, status, etag, body, error in
            Task { @MainActor in
                self?.handlePartComplete(
                    meta: meta,
                    status: status,
                    etag: etag,
                    body: body,
                    error: error
                )
            }
        }
        delegate.onFinishEvents = { [weak self] identifier in
            Task { @MainActor in
                self?.handleBackgroundEventsFinished(identifier: identifier)
            }
        }

        let queue = OperationQueue()
        queue.maxConcurrentOperationCount = 1
        queue.name = "com.sry.r2uploader.bg-delegate"

        bgDelegate = delegate
        bgSession = URLSession(configuration: config, delegate: delegate, delegateQueue: queue)
    }

    func noteBackgroundWake(identifier: String, completionHandler: @escaping () -> Void) {
        backgroundCompletionHandlers[identifier] = completionHandler
        guard identifier == Self.backgroundSessionID else {
            // Drain any obsolete session identifier cleanly so iOS never penalizes us.
            handleBackgroundEventsFinished(identifier: identifier)
            return
        }
        backgroundWakePending = true
        ensureBackgroundSession()
        claimTasks(reason: .backgroundWake)
    }

    private func handleBackgroundEventsFinished(identifier: String) {
        // Yield briefly on MainActor so any already-queued completion tasks
        // have a chance to run and retain a background assertion before we
        // tell iOS we finished processing events.
        Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: 250_000_000)
            guard let self else { return }
            if let handler = self.backgroundCompletionHandlers.removeValue(forKey: identifier) {
                handler()
            }
        }
    }

    func appBecameActive() {
        ensureBackgroundSession()
        claimTasks(reason: .foregroundReturn)
    }

    // MARK: - Task claiming

    private func claimTasks(reason: ClaimReason) {
        guard let session = bgSession else { return }
        session.getAllTasks { [weak self] tasks in
            Task { @MainActor in
                self?.applyClaimedTasks(tasks, reason: reason)
            }
        }
    }

    private func applyClaimedTasks(_ tasks: [URLSessionTask], reason: ClaimReason) {
        didClaimTasks = true
        let completedNumbers = Set(job?.completed.map(\.number) ?? [])

        for task in tasks {
            guard let uploadTask = task as? URLSessionUploadTask,
                  let meta = PartTaskMeta.parse(task.taskDescription) else { continue }

            let matchesJob = job != nil
                && job?.halted != true
                && meta.generation == currentGeneration
                && !completedNumbers.contains(meta.part)

            if matchesJob && (task.state == .running || task.state == .suspended) {
                var slot = activeParts[meta.part]
                    ?? ActivePart(generation: meta.generation, attempt: meta.attempt)
                slot.generation = meta.generation
                slot.attempt = meta.attempt
                slot.task = uploadTask
                if let job {
                    slot.sentBytes = min(task.countOfBytesSent, job.sizeOfPart(meta.part))
                }
                activeParts[meta.part] = slot
            } else if matchesJob && task.state == .completed {
                // Completion callback hasn't arrived yet; keep slot occupied to prevent duplicate.
                if activeParts[meta.part] == nil {
                    activeParts[meta.part] = ActivePart(
                        generation: meta.generation,
                        attempt: meta.attempt
                    )
                }
            } else if task.state == .running || task.state == .suspended {
                task.cancel()
                Self.deletePartFile(meta: meta)
            }
        }

        if !activeParts.isEmpty, job != nil {
            isUploading = true
            if statusText.isEmpty || statusText.hasPrefix("有未完成的上传") {
                statusText = "后台上传中（共 \(totalParts) 片，并发 \(Self.maxConcurrentParts)）"
            }
            speedSamples = [(Date(), sentBytes)]
            refreshSentBytes(force: true)
        }

        let shouldFill = pendingFill
            || backgroundWakePending
            || (reason == .foregroundReturn && isUploading)
        pendingFill = false
        backgroundWakePending = false

        if shouldFill, let job, job.halted != true, job.uploadID != nil {
            if selectedURL == nil { resolveBookmark() }
            if selectedURL != nil, !needsReselect {
                isUploading = true
                fillSlots()
            }
        }
    }

    // MARK: - File selection

    func selectFiles(_ urls: [URL]) {
        guard let url = urls.first else { return }
        let extras = Array(urls.dropFirst())
        extras.forEach { Self.deleteSandboxCopy($0) }
        let multiNote = extras.isEmpty
            ? ""
            : "（多选了 \(urls.count) 个，仅上传第一个，其余副本已删除）"

        errorText = nil
        completedInfo = nil
        completedKey = nil

        guard let size = Self.fileSize(of: url) else {
            Self.deleteSandboxCopy(url)
            errorText = "读取文件失败：无法获取文件大小，请重新选择"
            return
        }

        if var job {
            guard url.lastPathComponent == job.fileName, size == job.fileSize else {
                Self.deleteSandboxCopy(url)
                errorText = "所选文件与未完成任务不一致（需要 \(job.fileName)，\(Self.formatBytes(job.fileSize))）。要传新文件请先取消未完成任务。"
                return
            }
            let oldURL = selectedURL
            let adopted = Self.adoptSourceCopy(url)
            setSelected(url: adopted, size: size, displayName: job.fileName)
            job.bookmarkData = makeBookmark(adopted)
            self.job = job
            saveJob()
            needsReselect = false
            statusText = "已重新关联文件，可继续上传" + multiNote
            if let oldURL, oldURL.path != adopted.path {
                Self.deleteSandboxCopy(oldURL)
            }
            return
        }

        let oldURL = selectedURL
        let adopted = Self.adoptSourceCopy(url)
        setSelected(url: adopted, size: size, displayName: url.lastPathComponent)
        statusText = "已选择文件" + multiNote
        sentBytes = 0
        speedBytesPerSec = 0
        etaSeconds = nil
        if let oldURL, oldURL.path != adopted.path {
            Self.deleteSandboxCopy(oldURL)
        }
    }

    nonisolated static func normalizedPath(_ url: URL) -> String {
        url.resolvingSymlinksInPath().standardizedFileURL.path
    }

    nonisolated static func isSandboxCopy(_ url: URL) -> Bool {
        let filePath = normalizedPath(url)
        let homePath = normalizedPath(URL(fileURLWithPath: NSHomeDirectory(), isDirectory: true))
        let prefix = homePath.hasSuffix("/") ? homePath : homePath + "/"
        return filePath.hasPrefix(prefix)
    }

    nonisolated static func deleteSandboxCopy(_ url: URL) {
        guard isSandboxCopy(url) else { return }
        try? FileManager.default.removeItem(at: url)
    }

    private func setSelected(url: URL, size: Int64, displayName: String? = nil) {
        stopAccessing()
        selectedURL = url
        selectedName = displayName ?? url.lastPathComponent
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
        return try? url.bookmarkData(
            options: [],
            includingResourceValuesForKeys: nil,
            relativeTo: nil
        )
    }

    @discardableResult
    private func resolveBookmark() -> URL? {
        guard let job else { return nil }

        // 1. Primary path: check our protected Application Support/R2Uploader/source/ directory
        // directly. This avoids stale bookmarks and /var vs /private/var mismatches.
        let directURL = Self.sourceDirectory.appendingPathComponent(job.fileName)
        if Self.fileSize(of: directURL) == job.fileSize {
            Self.applyBackgroundProtection(directURL)
            setSelected(url: directURL, size: job.fileSize, displayName: job.fileName)
            needsReselect = false
            return directURL
        }

        // 2. Fallback: resolve persisted bookmark (e.g. migrating an older job still in Inbox).
        guard let data = job.bookmarkData else { return nil }
        var stale = false
        guard let url = try? URL(
            resolvingBookmarkData: data,
            options: [.withoutUI],
            relativeTo: nil,
            bookmarkDataIsStale: &stale
        ), Self.fileSize(of: url) == job.fileSize else { return nil }

        let adopted = Self.adoptSourceCopy(url)
        setSelected(url: adopted, size: job.fileSize, displayName: job.fileName)
        needsReselect = false
        if stale || Self.normalizedPath(adopted) != Self.normalizedPath(url), var updated = self.job {
            updated.bookmarkData = makeBookmark(adopted)
            self.job = updated
            saveJob()
        }
        return adopted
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

    // MARK: - Start / Pause / Cancel

    func start(config: R2Config) {
        guard !isUploading else { return }
        errorText = nil
        completedInfo = nil
        completedKey = nil
        let cfg = config.trimmed
        guard cfg.isComplete else {
            errorText = "请先在设置里填好 Account ID、桶名、Access Key ID 和 Secret Access Key"
            return
        }
        requestNotificationPermission()

        if var job {
            guard job.bucket == cfg.bucket, job.accountID == cfg.accountID else {
                errorText = "未完成任务属于桶 \(job.bucket)，与当前配置不一致。改回原配置续传，或取消该任务。"
                return
            }
            if selectedURL == nil { resolveBookmark() }
            guard selectedURL != nil, !needsReselect else {
                needsReselect = true
                errorText = "原文件无法自动打开，请重新选择同一文件（\(job.fileName)）再继续"
                return
            }
            job.attempts = [:]
            job.halted = false
            job.generation = (job.generation ?? 0) + 1
            self.job = job
            saveJob()
            runControl(config: cfg)
            return
        }

        guard let name = selectedName, selectedURL != nil else {
            errorText = "请先选择文件"
            return
        }
        let key = cfg.key(forFileName: name)
        statusText = "检查桶里是否已有同名文件…"
        Task { [weak self] in
            guard let self else { return }
            do {
                let existing = try await R2Client(config: cfg).headObject(key: key)
                if let existing {
                    self.pendingConfig = cfg
                    self.pendingKey = key
                    self.overwritePrompt = "桶里已有 \(key)（\(Self.formatBytes(existing))），要覆盖吗？"
                    self.statusText = ""
                } else {
                    self.beginNewJob(config: cfg, key: key)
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
        pendingConfig = nil
        pendingKey = nil
        beginNewJob(config: config, key: key)
    }

    func confirmRename() {
        overwritePrompt = nil
        guard let config = pendingConfig, let key = pendingKey else { return }
        pendingConfig = nil
        pendingKey = nil
        beginNewJob(config: config, key: Self.timestampedKey(key))
    }

    func dismissOverwrite() {
        overwritePrompt = nil
        pendingConfig = nil
        pendingKey = nil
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

    /// Choose a conservative, mobile-friendly part size while staying under 9,000 parts.
    private static func choosePartSize(for fileSize: Int64) -> Int64 {
        let mib: Int64 = 1024 * 1024
        let gib: Int64 = 1024 * mib
        let floorSize: Int64
        if fileSize >= 32 * gib {
            floorSize = 64 * mib
        } else if fileSize >= 4 * gib {
            floorSize = 32 * mib
        } else if fileSize >= 512 * mib {
            floorSize = 16 * mib
        } else {
            floorSize = 8 * mib
        }
        let maxPartsLimit: Int64 = 9000
        let raw = max(floorSize, (fileSize + maxPartsLimit - 1) / maxPartsLimit)
        return ((raw + mib - 1) / mib) * mib
    }

    private func beginNewJob(config: R2Config, key: String) {
        guard let url = selectedURL, let name = selectedName else { return }
        let partSize = Self.choosePartSize(for: selectedSize)
        job = UploadJob(
            key: key,
            fileName: name,
            fileSize: selectedSize,
            partSize: partSize,
            uploadID: nil,
            completed: [],
            bucket: config.bucket,
            accountID: config.accountID,
            bookmarkData: makeBookmark(url),
            createdAt: Date(),
            attempts: [:],
            generation: 1,
            halted: false
        )
        saveJob()
        sentBytes = 0
        speedBytesPerSec = 0
        etaSeconds = nil
        runControl(config: config)
    }

    func pause() {
        guard isUploading else { return }
        if completing {
            statusText = "正在合并分片，无法暂停，请稍候"
            return
        }
        stopIntent = .pause
        haltUploading()
        runTask?.cancel()
        statusText = "已暂停，进度已保存，可随时继续上传"
    }

    func cancelJob(config: R2Config) {
        if completing {
            statusText = "正在合并分片，无法取消，请稍候"
            return
        }
        Task { [weak self] in
            guard let self, self.job != nil else { return }
            if self.isUploading || self.runTask != nil {
                self.stopIntent = .cancel
                self.statusText = "正在取消…"
                self.haltUploading()
                self.runTask?.cancel()
                await self.runTask?.value
            }
            self.stopIntent = .none
            guard let job = self.job else { return }
            if let uploadID = job.uploadID {
                do {
                    try await R2Client(config: config.trimmed)
                        .abortMultipartUpload(key: job.key, uploadID: uploadID)
                } catch {
                    if var retained = self.job {
                        retained.halted = true
                        self.job = retained
                        self.saveJob()
                    }
                    self.errorText = "取消服务器分片失败，任务已保留，可再点取消重试："
                        + ((error as? R2Error)?.message ?? error.localizedDescription)
                    return
                }
            }
            self.clearJob()
            self.statusText = "已取消，未完成任务已清除"
        }
    }

    private func haltUploading() {
        if var current = job {
            current.halted = true
            current.generation = (current.generation ?? 0) + 1
            job = current
            saveJob()
        }
        for part in activeParts.values {
            part.retryTask?.cancel()
            part.task?.cancel()
        }
        activeParts = [:]
        Self.deleteAllPartFiles()
        isUploading = false
        speedBytesPerSec = 0
        etaSeconds = nil
        refreshSentBytes(force: true)
    }

    private func clearJob() {
        let copyURL = selectedURL
        for part in activeParts.values {
            part.retryTask?.cancel()
            part.task?.cancel()
        }
        activeParts = [:]
        job = nil
        Self.deleteJobFile()
        Self.deleteAllPartFiles()
        isUploading = false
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

    // MARK: - Control plane

    private func runControl(config: R2Config) {
        stopIntent = .none
        isUploading = true
        ensureBackgroundSession()
        retainBackgroundAssertion()
        runTask = Task { [weak self] in
            defer { self?.releaseBackgroundAssertion() }
            await self?.executeControl(config: config)
        }
    }

    private func executeControl(config: R2Config) async {
        defer { runTask = nil }
        guard var job, selectedURL != nil else {
            isUploading = false
            errorText = "文件不可用，请重新选择"
            return
        }
        let generation = currentGeneration
        let client = R2Client(config: config)

        do {
            if job.fileSize == 0 {
                statusText = "上传空文件…"
                try await client.putObject(key: job.key, body: Data())
                try await verify(client: client, job: job)
                guard generation == currentGeneration else { return }
                finishSuccess(job: job)
                return
            }

            if let uploadID = job.uploadID {
                statusText = "与服务器对齐已传分片…"
                do {
                    let serverParts = try await client.listParts(key: job.key, uploadID: uploadID)
                    guard generation == currentGeneration, self.job != nil else { return }
                    job = self.job ?? job
                    job.completed = serverParts
                        .filter { $0.key >= 1 && $0.key <= job.totalParts }
                        .map { PartRecord(number: $0.key, etag: $0.value) }
                        .sorted { $0.number < $1.number }
                    self.job = job
                    saveJob()
                    refreshSentBytes(force: true)
                } catch let err as R2Error where err.code == "NoSuchUpload" {
                    guard generation == currentGeneration, self.job != nil else { return }
                    statusText = "分片会话已失效，重新创建会话…"
                    job = self.job ?? job
                    job.uploadID = nil
                    job.completed = []
                    self.job = job
                    saveJob()
                    refreshSentBytes(force: true)
                }
            }

            if job.uploadID == nil {
                statusText = "创建分片上传会话…"
                let uploadID = try await client.createMultipartUpload(key: job.key)
                guard generation == currentGeneration, var current = self.job else { return }
                current.uploadID = uploadID
                job = current
                self.job = job
                saveJob()
            }

            guard stopIntent == .none, generation == currentGeneration else { return }
            speedSamples = [(Date(), sentBytes)]
            let missing = missingParts()
            statusText = missing.isEmpty
                ? "分片已全部传完，正在合并…"
                : "上传中（共 \(job.totalParts) 片，每片 \(Self.formatBytes(job.partSize))，并发 \(Self.maxConcurrentParts)）"
            fillSlots()
        } catch {
            guard generation == currentGeneration else { return }
            switch stopIntent {
            case .pause:
                statusText = "已暂停，进度已保存，可继续上传"
            case .cancel:
                statusText = "正在取消…"
            case .none:
                if Task.isCancelled {
                    statusText = "已暂停，进度已保存，可继续上传"
                } else {
                    let message = (error as? R2Error)?.message ?? error.localizedDescription
                    errorText = message
                    statusText = "上传中断，进度已保存，可继续上传"
                    if var current = self.job {
                        current.halted = true
                        self.job = current
                        saveJob()
                    }
                    sendNotification(title: "R2上传失败", body: "\(job.fileName)：\(message)")
                }
            }
            isUploading = false
            refreshSentBytes(force: true)
        }
    }

    private func verify(client: R2Client, job: UploadJob) async throws {
        statusText = "核对上传结果…"
        guard let size = try await client.headObject(key: job.key) else {
            throw R2Error(message: "核对失败：桶里找不到 \(job.key)")
        }
        guard size == job.fileSize else {
            throw R2Error(
                message: "核对失败：桶里大小 \(Self.formatBytes(size)) 与本地 \(Self.formatBytes(job.fileSize)) 不一致"
            )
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
        isUploading = false
        completing = false
        self.job = nil
        Self.deleteJobFile()
        Self.deleteAllPartFiles()
        activeParts = [:]
        selectedURL = nil
        selectedName = nil
        selectedSize = 0
        stopAccessing()
        if let copyURL { Self.deleteSandboxCopy(copyURL) }
        sendNotification(
            title: "R2上传完成",
            body: "\(job.fileName)（\(Self.formatBytes(job.fileSize))）已上传至 \(job.bucket)"
        )
    }

    // MARK: - Scheduling & part upload

    private func missingParts() -> [Int] {
        guard let job else { return [] }
        let done = Set(job.completed.map(\.number))
        return (1...job.totalParts).filter { !done.contains($0) }
    }

    private func currentConfigForJob() -> R2Config? {
        var config = R2Config.load().trimmed
        if let job {
            config.bucket = job.bucket
            config.accountID = job.accountID
        }
        guard config.isComplete else { return nil }
        return config
    }

    private func fillSlots() {
        guard let job, job.halted != true, job.uploadID != nil,
              stopIntent == .none, !completing else { return }
        guard didClaimTasks else {
            pendingFill = true
            return
        }
        if selectedURL == nil { resolveBookmark() }
        guard selectedURL != nil, !needsReselect else {
            needsReselect = true
            isUploading = false
            if var current = self.job {
                current.halted = true
                self.job = current
                saveJob()
            }
            errorText = "原文件无法自动打开，请重新选择同一文件（\(job.fileName)）再继续"
            return
        }

        let missing = missingParts()
        if missing.isEmpty {
            if activeParts.isEmpty {
                startComplete()
            }
            return
        }

        isUploading = true
        for number in missing {
            if activeParts.count >= Self.maxConcurrentParts { break }
            if activeParts[number] != nil { continue }
            let nextAttempt = (job.attempts?[String(number)] ?? 0) + 1
            activeParts[number] = ActivePart(generation: currentGeneration, attempt: nextAttempt)
            prepareAndUpload(part: number, generation: currentGeneration, attempt: nextAttempt)
        }
    }

    private func prepareAndUpload(
        part number: Int,
        generation: Int,
        attempt: Int,
        prepareAttempt: Int = 1
    ) {
        guard let job, let uploadID = job.uploadID, let fileURL = selectedURL else {
            activeParts[number] = nil
            return
        }
        let offset = Int64(number - 1) * job.partSize
        let length = job.sizeOfPart(number)
        let meta = PartTaskMeta(part: number, generation: generation, attempt: attempt)
        let partFile = Self.partFileURL(meta: meta)

        retainBackgroundAssertion()
        Task.detached(priority: .utility) { [weak self] in
            do {
                try Self.slicePartToFile(
                    source: fileURL,
                    offset: offset,
                    length: length,
                    destination: partFile
                )
                await self?.enqueuePreparedPart(
                    meta: meta,
                    uploadID: uploadID,
                    partFile: partFile
                )
            } catch {
                let message = (error as? R2Error)?.message ?? error.localizedDescription
                await self?.handlePrepareFailure(
                    meta: meta,
                    message: message,
                    prepareAttempt: prepareAttempt
                )
            }
            await self?.releaseBackgroundAssertion()
        }
    }

    private func enqueuePreparedPart(meta: PartTaskMeta, uploadID: String, partFile: URL) {
        guard meta.generation == currentGeneration,
              var job, job.halted != true,
              stopIntent == .none,
              let slot = activeParts[meta.part],
              slot.generation == meta.generation,
              slot.attempt == meta.attempt else {
            Self.deletePartFile(meta: meta)
            return
        }
        guard let config = currentConfigForJob() else {
            Self.deletePartFile(meta: meta)
            failUpload(message: "读取密钥失败，请在设置里重新填写后点继续上传")
            return
        }
        ensureBackgroundSession()
        guard let session = bgSession else {
            Self.deletePartFile(meta: meta)
            failUpload(message: "后台上传会话创建失败，进度已保存，可继续上传")
            return
        }

        var attempts = job.attempts ?? [:]
        attempts[String(meta.part)] = meta.attempt
        job.attempts = attempts
        self.job = job
        saveJob()

        // Freshly signed right before enqueueing.
        let request = R2Client(config: config).signedUploadPartRequest(
            key: job.key,
            uploadID: uploadID,
            number: meta.part
        )
        let task = session.uploadTask(with: request, fromFile: partFile)
        task.taskDescription = meta.description

        var updatedSlot = slot
        updatedSlot.task = task
        updatedSlot.retryTask = nil
        updatedSlot.sentBytes = 0
        activeParts[meta.part] = updatedSlot
        isUploading = true
        task.resume()
    }

    private func handlePrepareFailure(meta: PartTaskMeta, message: String, prepareAttempt: Int) {
        Self.deletePartFile(meta: meta)
        guard meta.generation == currentGeneration,
              let slot = activeParts[meta.part],
              slot.generation == meta.generation,
              slot.attempt == meta.attempt else { return }

        if prepareAttempt < Self.maxPrepareAttempts, job?.halted != true, stopIntent == .none {
            statusText = "第 \(meta.part) 片读取重试中（\(prepareAttempt)/\(Self.maxPrepareAttempts)）…"
            let delay = UInt64(min(16, prepareAttempt * 2))
            retainBackgroundAssertion()
            let retryTask = Task { [weak self] in
                defer { self?.releaseBackgroundAssertion() }
                try? await Task.sleep(nanoseconds: delay * 1_000_000_000)
                guard !Task.isCancelled,
                      let self,
                      meta.generation == self.currentGeneration,
                      self.job?.halted != true,
                      self.stopIntent == .none,
                      let cur = self.activeParts[meta.part],
                      cur.generation == meta.generation,
                      cur.attempt == meta.attempt else { return }
                if self.selectedURL == nil
                    || Self.fileSize(of: self.selectedURL!) != self.job?.fileSize {
                    self.resolveBookmark()
                }
                guard self.selectedURL != nil, !self.needsReselect else {
                    self.failUpload(message: "第 \(meta.part) 片准备失败：\(message)")
                    return
                }
                self.prepareAndUpload(
                    part: meta.part,
                    generation: meta.generation,
                    attempt: meta.attempt,
                    prepareAttempt: prepareAttempt + 1
                )
            }
            var updatedSlot = slot
            updatedSlot.retryTask = retryTask
            activeParts[meta.part] = updatedSlot
            return
        }
        failUpload(message: "第 \(meta.part) 片准备失败（已重试 \(prepareAttempt) 次）：\(message)")
    }

    private func handlePartProgress(meta: PartTaskMeta, sent: Int64) {
        guard meta.generation == currentGeneration,
              let job,
              var slot = activeParts[meta.part],
              slot.generation == meta.generation,
              slot.attempt == meta.attempt else { return }
        slot.sentBytes = min(sent, job.sizeOfPart(meta.part))
        activeParts[meta.part] = slot
        refreshSentBytes(force: false)
    }

    private func handlePartComplete(
        meta: PartTaskMeta,
        status: Int?,
        etag: String?,
        body: Data,
        error: Error?
    ) {
        Self.deletePartFile(meta: meta)

        guard meta.generation == currentGeneration,
              var job, job.halted != true,
              stopIntent == .none else { return }

        guard let slot = activeParts[meta.part],
              slot.generation == meta.generation,
              slot.attempt == meta.attempt else { return }

        activeParts[meta.part] = nil

        if error == nil, status == 200, let etag, !etag.isEmpty {
            if let existingIdx = job.completed.firstIndex(where: { $0.number == meta.part }) {
                job.completed[existingIdx].etag = etag
            } else {
                job.completed.append(PartRecord(number: meta.part, etag: etag))
                job.completed.sort { $0.number < $1.number }
            }
            job.attempts?[String(meta.part)] = nil
            self.job = job
            saveJob()
            statusText = "上传中（\(job.completed.count)/\(job.totalParts) 片已完成，并发 \(Self.maxConcurrentParts)）"
            refreshSentBytes(force: true)
            fillSlots()
            return
        }

        // System-initiated cancellation (e.g. app swiped away): halt cleanly without auto-retry.
        if let urlError = error as? URLError, urlError.code == .cancelled {
            job.halted = true
            self.job = job
            saveJob()
            if activeParts.isEmpty {
                isUploading = false
                statusText = "上传已停止，进度已保存，点「继续上传」断点续传"
            }
            refreshSentBytes(force: true)
            return
        }

        let failure: R2Error
        let retryable: Bool
        if let status {
            failure = R2Client.errorFrom(status: status, body: body, context: "第 \(meta.part) 片上传")
            retryable = failure.isRetryable || (error == nil && status == 200)
        } else {
            failure = R2Error(
                message: "第 \(meta.part) 片上传失败：" + (error?.localizedDescription ?? "无 HTTP 响应")
            )
            retryable = true
        }

        // Retry ONLY this failed part; healthy in-flight parts keep uploading undisturbed.
        if retryable, meta.attempt < Self.maxPartAttempts {
            let nextAttempt = meta.attempt + 1
            let baseDelay = min(30, 1 << min(5, meta.attempt)) // 2, 4, 8, 16, 30, 30...
            let jitterMs = Int.random(in: 0...1000)
            let delayNs = UInt64(baseDelay) * 1_000_000_000 + UInt64(jitterMs) * 1_000_000

            statusText = "第 \(meta.part) 片重试中（\(meta.attempt)/\(Self.maxPartAttempts)），其余分片继续传输…"
            retainBackgroundAssertion()
            let retryTask = Task { [weak self] in
                defer { self?.releaseBackgroundAssertion() }
                try? await Task.sleep(nanoseconds: delayNs)
                guard !Task.isCancelled,
                      let self,
                      meta.generation == self.currentGeneration,
                      self.job?.halted != true,
                      self.stopIntent == .none,
                      let cur = self.activeParts[meta.part],
                      cur.generation == meta.generation,
                      cur.attempt == nextAttempt else { return }
                self.prepareAndUpload(
                    part: meta.part,
                    generation: meta.generation,
                    attempt: nextAttempt
                )
            }
            activeParts[meta.part] = ActivePart(
                generation: meta.generation,
                attempt: nextAttempt,
                retryTask: retryTask
            )
            refreshSentBytes(force: true)
            return
        }

        failUpload(message: failure.message + (retryable ? "（已重试 \(meta.attempt) 次）" : ""))
    }

    private func failUpload(message: String) {
        let fileName = job?.fileName ?? ""
        haltUploading()
        errorText = message
        statusText = "上传中断，已传分片已保存，可点「继续上传」续传"
        if !fileName.isEmpty {
            sendNotification(title: "R2上传失败", body: "\(fileName)：\(message)")
        }
    }

    // MARK: - Complete & verify

    private func startComplete() {
        guard let job, job.uploadID != nil, !completing else { return }
        guard job.completed.count == job.totalParts else { return }
        guard let config = currentConfigForJob() else {
            failUpload(message: "读不到已保存的密钥，请在设置里重新填写后点继续完成合并")
            return
        }
        completing = true
        isUploading = true
        statusText = "分片已全部传完，正在合并…"
        let generation = currentGeneration
        retainBackgroundAssertion()
        completeTask = Task { [weak self] in
            defer { self?.releaseBackgroundAssertion() }
            await self?.executeComplete(config: config, generation: generation)
        }
    }

    private func executeComplete(config: R2Config, generation: Int) async {
        defer { completeTask = nil }
        guard let job, let uploadID = job.uploadID else {
            completing = false
            isUploading = false
            return
        }
        let client = R2Client(config: config)
        do {
            do {
                try await client.completeMultipartUpload(
                    key: job.key,
                    uploadID: uploadID,
                    parts: job.completed.map { ($0.number, $0.etag) }
                )
            } catch let err as R2Error where err.code == "NoSuchUpload" {
                statusText = "合并会话已结束，核对文件…"
            }
            try await verify(client: client, job: job)
            guard generation == currentGeneration, self.job != nil else {
                completing = false
                return
            }
            finishSuccess(job: job)
        } catch {
            completing = false
            isUploading = false
            if var current = self.job {
                current.halted = true
                self.job = current
                saveJob()
            }
            let message = (error as? R2Error)?.message ?? error.localizedDescription
            errorText = "分片已全部传完，但合并失败：\(message)"
            statusText = "点「继续上传」重试合并，无需重传分片"
            sendNotification(title: "R2上传合并失败", body: "\(job.fileName)：分片已传完，打开 App 点继续完成合并")
            refreshSentBytes(force: true)
        }
    }

    // MARK: - Notifications

    private func requestNotificationPermission() {
        UNUserNotificationCenter.current().requestAuthorization(options: [.alert, .sound]) { _, _ in }
    }

    private func sendNotification(title: String, body: String) {
        let content = UNMutableNotificationContent()
        content.title = title
        content.body = body
        content.sound = .default
        let request = UNNotificationRequest(
            identifier: "r2uploader-\(UUID().uuidString)",
            content: content,
            trigger: nil
        )
        UNUserNotificationCenter.current().add(request)
    }

    // MARK: - Progress & speed

    private func refreshSentBytes(force: Bool) {
        guard let job else { return }
        let completedBytes = job.completed.reduce(Int64(0)) { $0 + job.sizeOfPart($1.number) }
        let inFlightBytes = activeParts.values.reduce(Int64(0)) { $0 + $1.sentBytes }
        sentBytes = min(job.fileSize, completedBytes + inFlightBytes)

        let now = Date()
        if !force, let last = speedSamples.last, now.timeIntervalSince(last.0) < 0.5 {
            return
        }
        speedSamples.append((now, sentBytes))
        speedSamples.removeAll { now.timeIntervalSince($0.0) > 8 }
        if let first = speedSamples.first, speedSamples.count > 1 {
            let dt = now.timeIntervalSince(first.0)
            if dt > 1 {
                speedBytesPerSec = max(0, Double(sentBytes - first.1) / dt)
                etaSeconds = speedBytesPerSec > 0
                    ? Double(max(0, job.fileSize - sentBytes)) / speedBytesPerSec
                    : nil
            }
        }
    }

    // MARK: - File storage & protection

    nonisolated static var r2Directory: URL {
        let base = FileManager.default.urls(
            for: .applicationSupportDirectory,
            in: .userDomainMask
        ).first!
        return base.appendingPathComponent("R2Uploader", isDirectory: true)
    }

    nonisolated static var sourceDirectory: URL {
        r2Directory.appendingPathComponent("source", isDirectory: true)
    }

    nonisolated static var partsDirectory: URL {
        r2Directory.appendingPathComponent("parts", isDirectory: true)
    }

    nonisolated static func applyBackgroundProtection(_ url: URL) {
        try? FileManager.default.setAttributes(
            [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
            ofItemAtPath: url.path
        )
    }

    @discardableResult
    nonisolated static func ensureProtectedDirectory(_ dir: URL) -> URL {
        try? FileManager.default.createDirectory(
            at: dir,
            withIntermediateDirectories: true,
            attributes: [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication]
        )
        applyBackgroundProtection(r2Directory)
        applyBackgroundProtection(dir)
        // Exclude large temporary source/part copies from iCloud backup.
        var root = r2Directory
        var values = URLResourceValues()
        values.isExcludedFromBackup = true
        try? root.setResourceValues(values)
        return dir
    }

    nonisolated static func adoptSourceCopy(_ url: URL) -> URL {
        guard isSandboxCopy(url) else { return url }
        let dir = ensureProtectedDirectory(sourceDirectory)
        let normSourceParent = normalizedPath(url.deletingLastPathComponent())
        let normDir = normalizedPath(dir)
        if normSourceParent == normDir {
            applyBackgroundProtection(url)
            return url
        }
        let destination = dir.appendingPathComponent(url.lastPathComponent)
        if normalizedPath(destination) != normalizedPath(url) {
            try? FileManager.default.removeItem(at: destination)
        }
        do {
            try FileManager.default.moveItem(at: url, to: destination)
            applyBackgroundProtection(destination)
            return destination
        } catch {
            // Fallback: copy? No, a 16GB copy would double disk usage; lower protection in place.
            applyBackgroundProtection(url)
            return url
        }
    }

    nonisolated static func partFileURL(meta: PartTaskMeta) -> URL {
        ensureProtectedDirectory(partsDirectory)
            .appendingPathComponent("part-\(meta.generation)-\(meta.part)-\(meta.attempt).bin")
    }

    nonisolated static func deletePartFile(meta: PartTaskMeta) {
        try? FileManager.default.removeItem(at: partFileURL(meta: meta))
    }

    static func deleteAllPartFiles() {
        let dir = ensureProtectedDirectory(partsDirectory)
        if let names = try? FileManager.default.contentsOfDirectory(atPath: dir.path) {
            for name in names {
                try? FileManager.default.removeItem(at: dir.appendingPathComponent(name))
            }
        }
    }

    /// Stream-slice one part to disk in 2 MiB chunks inside `autoreleasepool`.
    /// No SHA256 hashing is performed because UploadPart uses `UNSIGNED-PAYLOAD` over HTTPS.
    nonisolated static func slicePartToFile(
        source: URL,
        offset: Int64,
        length: Int64,
        destination: URL
    ) throws {
        let started = source.startAccessingSecurityScopedResource()
        defer { if started { source.stopAccessingSecurityScopedResource() } }

        let reader: FileHandle
        do {
            reader = try FileHandle(forReadingFrom: source)
        } catch {
            let nsError = error as NSError
            let exists = FileManager.default.fileExists(atPath: source.path)
            let parent = source.deletingLastPathComponent().lastPathComponent
            throw R2Error(
                message: "读取文件失败：无法打开 \(parent)/\(source.lastPathComponent)"
                    + "（\(exists ? "文件存在，可能是数据保护或权限问题" : "文件不存在")，"
                    + "\(nsError.domain) \(nsError.code)）"
            )
        }
        defer { try? reader.close() }

        do {
            try reader.seek(toOffset: UInt64(offset))
        } catch {
            let nsError = error as NSError
            throw R2Error(
                message: "读取文件失败：定位第 \(offset) 字节失败（\(nsError.domain) \(nsError.code)）"
            )
        }

        ensureProtectedDirectory(destination.deletingLastPathComponent())
        try? FileManager.default.removeItem(at: destination)

        guard FileManager.default.createFile(
            atPath: destination.path,
            contents: nil,
            attributes: [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication]
        ) else {
            throw R2Error(message: "创建分片临时文件失败，请检查手机剩余空间")
        }
        applyBackgroundProtection(destination)

        let writer: FileHandle
        do {
            writer = try FileHandle(forWritingTo: destination)
        } catch {
            try? FileManager.default.removeItem(at: destination)
            let nsError = error as NSError
            throw R2Error(
                message: "写入分片临时文件失败（\(nsError.domain) \(nsError.code)），请检查剩余空间"
            )
        }
        defer { try? writer.close() }

        var remaining = length
        while remaining > 0 {
            let chunkCount: Int = try autoreleasepool {
                let toRead = Int(min(Int64(sliceChunkBytes), remaining))
                let chunk: Data
                do {
                    chunk = try reader.read(upToCount: toRead) ?? Data()
                } catch {
                    try? FileManager.default.removeItem(at: destination)
                    let nsError = error as NSError
                    throw R2Error(
                        message: "读取文件失败（\(nsError.domain) \(nsError.code)）"
                    )
                }
                if chunk.isEmpty { return 0 }
                do {
                    try writer.write(contentsOf: chunk)
                } catch {
                    try? FileManager.default.removeItem(at: destination)
                    let nsError = error as NSError
                    throw R2Error(
                        message: "写分片临时文件失败（\(nsError.domain) \(nsError.code)），请检查剩余空间"
                    )
                }
                return chunk.count
            }
            if chunkCount == 0 { break }
            remaining -= Int64(chunkCount)
        }

        guard remaining == 0 else {
            try? FileManager.default.removeItem(at: destination)
            throw R2Error(
                message: "读取文件失败：第 \(offset) 字节处只读到 \(length - remaining)/\(length) 字节，文件可能已变化"
            )
        }
    }

    // MARK: - Job persistence

    private static var jobFileURL: URL {
        ensureProtectedDirectory(r2Directory).appendingPathComponent("job.json")
    }

    private func saveJob() {
        guard let job else { return }
        if let data = try? JSONEncoder().encode(job) {
            try? data.write(to: Self.jobFileURL, options: .atomic)
            Self.applyBackgroundProtection(Self.jobFileURL)
        }
    }

    private static func loadJob() -> UploadJob? {
        guard let data = try? Data(contentsOf: jobFileURL) else { return nil }
        applyBackgroundProtection(jobFileURL)
        return try? JSONDecoder().decode(UploadJob.self, from: data)
    }

    private static func deleteJobFile() {
        try? FileManager.default.removeItem(at: jobFileURL)
    }

    // MARK: - Formatting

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
