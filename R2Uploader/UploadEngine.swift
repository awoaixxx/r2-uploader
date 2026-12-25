import Foundation
import UIKit
import Combine
import CryptoKit
import UserNotifications

struct PartRecord: Codable {
    var number: Int
    var etag: String
}

/// Persisted unfinished upload, so killing the app / pausing / losing the
/// network never loses the multipart session: resume re-aligns with
/// ListParts and only sends the missing parts.
///
/// `attempts` / `generation` / `halted` are optional so a job.json written
/// by the foreground-only 1.2 still decodes.
/// - attempts: per-part enqueue count, so the 5-retry budget survives the
///   system relaunching the app for background-session events.
/// - generation: bumped on every pause/cancel/halt/start; background tasks
///   carry it in taskDescription, so a cancelled task's late callback can
///   never be mistaken for a freshly enqueued task for the same part.
/// - halted: paused / failed / merge-failed. A halted job never restarts
///   itself; only the user tapping 继续 (or a background-session wake for a
///   non-halted job) drives it again.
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
    // 1.6: prepare-failure bookkeeping, optional for old job.json compat.
    var prepareAttempts: [String: Int]?
    var consecutivePrepareFailures: Int?
    var lastPrepareError: String?

    var totalParts: Int {
        fileSize == 0 ? 1 : Int((fileSize + partSize - 1) / partSize)
    }
    func sizeOfPart(_ number: Int) -> Int64 {
        let offset = Int64(number - 1) * partSize
        return max(0, min(partSize, fileSize - offset))
    }
}

/// Delegate for the background URLSession. Lives off the main actor on a
/// serial queue; every callback hops to the engine on the MainActor.
/// Response bodies (small S3 XML) are accumulated per task so UploadPart
/// failures keep their HTTP status + R2 error code/message.
final class BackgroundSessionDelegate: NSObject, URLSessionDataDelegate,
                                       @unchecked Sendable {
    var onProgress: (@Sendable (Int, Int, Int64) -> Void)?
    var onComplete: (@Sendable (Int, Int, Int?, String?, Data, Error?) -> Void)?
    var onFinishEvents: (@Sendable () -> Void)?

    private let lock = NSLock()
    private var bodies: [Int: Data] = [:]
    private var lastReported: [Int: Int64] = [:]

    /// taskDescription is "part:<number>:<generation>".
    static func parseTaskDescription(_ text: String?) -> (part: Int, generation: Int)? {
        guard let text else { return nil }
        let fields = text.split(separator: ":")
        guard fields.count == 3, fields[0] == "part",
              let part = Int(fields[1]), let generation = Int(fields[2])
        else { return nil }
        return (part, generation)
    }

    func urlSession(_ session: URLSession, task: URLSessionTask,
                    didSendBodyData bytesSent: Int64,
                    totalBytesSent: Int64,
                    totalBytesExpectedToSend: Int64) {
        guard let parsed = Self.parseTaskDescription(task.taskDescription) else { return }
        lock.lock()
        let last = lastReported[task.taskIdentifier] ?? 0
        let shouldReport = totalBytesSent - last >= 512 * 1024
            || totalBytesSent == totalBytesExpectedToSend
        if shouldReport { lastReported[task.taskIdentifier] = totalBytesSent }
        lock.unlock()
        if shouldReport {
            onProgress?(parsed.part, parsed.generation, totalBytesSent)
        }
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask,
                    didReceive data: Data) {
        lock.lock()
        bodies[dataTask.taskIdentifier, default: Data()].append(data)
        lock.unlock()
    }

    func urlSession(_ session: URLSession, task: URLSessionTask,
                    didCompleteWithError error: Error?) {
        lock.lock()
        let body = bodies.removeValue(forKey: task.taskIdentifier) ?? Data()
        lastReported[task.taskIdentifier] = nil
        lock.unlock()
        guard let parsed = Self.parseTaskDescription(task.taskDescription) else { return }
        let http = task.response as? HTTPURLResponse
        onComplete?(parsed.part, parsed.generation, http?.statusCode,
                    http?.value(forHTTPHeaderField: "ETag"), body, error)
    }

    func urlSessionDidFinishEvents(forBackgroundURLSession session: URLSession) {
        onFinishEvents?()
    }
}

/// Multipart upload engine. Control-plane calls (Create/ListParts/Complete/
/// Head) run in the foreground or under a background-task assertion; the
/// parts themselves are upload tasks on a background URLSession, so they
/// keep going with the screen locked or the app in the background, and the
/// system relaunches the app to deliver completions. Manually swiping the
/// app away cancels background tasks (system behaviour): the job stays
/// persisted and 继续 resumes it.
@MainActor
final class UploadEngine: ObservableObject {
    static let shared = UploadEngine()
    // 1.5 raised concurrency 4 -> 8. A background session reconnected by
    // identifier keeps its original configuration, so the old session
    // would keep capping connections per host at 4: new parts go on a v2
    // session created with 8, while the legacy session is still created
    // (same delegate) purely to drain/claim any pre-1.5 tasks. Claimed
    // legacy tasks occupy their part slots, so no completed or in-flight
    // part is ever re-enqueued; resume still aligns via ListParts.
    static let backgroundSessionID = "com.sry.r2uploader.background.v2"
    static let legacyBackgroundSessionID = "com.sry.r2uploader.background"
    private static let maxConcurrentParts = 8
    private static let maxPartAttempts = 5
    /// Slicing a 64MiB part (read + write + SHA256) is heavy; 8 of those
    /// at once in a background wake is what made prepare fragile. Upload
    /// concurrency stays 8, prepare concurrency is capped at 2.
    private static let maxConcurrentPrepares = 2
    /// Consecutive prepare failures before halting the whole upload.
    /// One bad prepare only defers that part; it must not kill the job.
    private static let maxConsecutivePrepareFailures = 12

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
    /// Read-back data-protection classes + free space, shown in the UI so
    /// a prepare failure screenshot carries the evidence with it.
    @Published var diagnosticText: String?

    @Published var sentBytes: Int64 = 0
    @Published var speedBytesPerSec: Double = 0
    @Published var etaSeconds: Double?

    private var selectedURL: URL?
    private var accessingURL: URL?
    private var runTask: Task<Void, Never>?
    private var completeTask: Task<Void, Never>?
    private var completing = false
    private enum StopIntent { case none, pause, cancel }
    private var stopIntent: StopIntent = .none
    private var inFlight: [Int: Int64] = [:]
    private var speedSamples: [(Date, Int64)] = []
    private var pendingConfig: R2Config?
    private var pendingKey: String?

    // Background session state.
    private var bgSession: URLSession?
    private var legacyBgSession: URLSession?
    private var bgDelegate: BackgroundSessionDelegate?
    /// part number -> generation that owns the slot (preparing, in flight,
    /// or waiting out a retry backoff).
    private var activeParts: [Int: Int] = [:]
    private var activeTasks: [Int: URLSessionUploadTask] = [:]
    private var didClaimTasks = false
    private var pendingFill = false
    private var backgroundWakePending = false
    private var backgroundCompletionHandler: (() -> Void)?
    private var assertionID: UIBackgroundTaskIdentifier = .invalid

    // Prepare scheduling (1.6): at most 2 slices at a time, the rest
    // queue here while still holding their upload slot in activeParts.
    private var preparingCount = 0
    private var prepareQueue: [(number: Int, generation: Int)] = []
    /// Parts whose prepare failed and are waiting out a backoff; they do
    /// not hold a slot, other missing parts fill in meanwhile.
    private var deferredPrepareUntil: [Int: Date] = [:]
    private var prepareAssertions: [String: UIBackgroundTaskIdentifier] = [:]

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
                statusText = "有未完成的上传，但原文件已无法自动打开，请重新选择同一文件续传"
            }
            if let lastError = job.lastPrepareError, !lastError.isEmpty {
                errorText = lastError
            }
            refreshSentBytes()
            updateDiagnostics()
        }
        ensureBackgroundSession()
        claimTasks(reason: .coldLaunch)
    }

    // MARK: - Background session plumbing

    func ensureBackgroundSession() {
        guard bgSession == nil else { return }
        func makeConfig(_ identifier: String) -> URLSessionConfiguration {
            let config = URLSessionConfiguration.background(
                withIdentifier: identifier)
            config.sessionSendsLaunchEvents = true
            config.isDiscretionary = false
            config.waitsForConnectivity = true
            config.timeoutIntervalForRequest = 3600
            config.timeoutIntervalForResource = 7 * 24 * 3600
            config.httpMaximumConnectionsPerHost = Self.maxConcurrentParts
            return config
        }
        let delegate = BackgroundSessionDelegate()
        delegate.onProgress = { [weak self] part, generation, sent in
            Task { @MainActor in
                self?.handlePartProgress(part: part, generation: generation, sent: sent)
            }
        }
        delegate.onComplete = { [weak self] part, generation, status, etag, body, error in
            Task { @MainActor in
                self?.handlePartComplete(part: part, generation: generation,
                                         status: status, etag: etag,
                                         body: body, error: error)
            }
        }
        delegate.onFinishEvents = { [weak self] in
            Task { @MainActor in self?.handleBackgroundEventsFinished() }
        }
        let queue = OperationQueue()
        queue.maxConcurrentOperationCount = 1
        queue.name = "com.sry.r2uploader.background-delegate"
        bgDelegate = delegate
        bgSession = URLSession(
            configuration: makeConfig(Self.backgroundSessionID),
            delegate: delegate, delegateQueue: queue)
        // Drain-only: receives completions for tasks enqueued by <=1.4.
        // No new task is ever enqueued on the legacy session.
        legacyBgSession = URLSession(
            configuration: makeConfig(Self.legacyBackgroundSessionID),
            delegate: delegate, delegateQueue: queue)
    }

    /// Called by the AppDelegate when the system relaunches us for
    /// background-session events. The completion handler must be called
    /// once urlSessionDidFinishEvents fires.
    func noteBackgroundWake(completionHandler: @escaping () -> Void) {
        backgroundCompletionHandler = completionHandler
        backgroundWakePending = true
        ensureBackgroundSession()
        claimTasks(reason: .backgroundWake)
    }

    private func handleBackgroundEventsFinished() {
        let handler = backgroundCompletionHandler
        backgroundCompletionHandler = nil
        handler?()
    }

    /// App returned to the foreground: re-claim tasks (calibrating progress
    /// from countOfBytesSent) and top up slots if an upload was running.
    func appBecameActive() {
        ensureBackgroundSession()
        updateDiagnostics()
        claimTasks(reason: .foregroundReturn)
    }

    private enum ClaimReason { case coldLaunch, foregroundReturn, backgroundWake }

    private func claimTasks(reason: ClaimReason) {
        guard let session = bgSession else { return }
        let legacy = legacyBgSession
        // Claim from both the v2 session and the legacy (<=1.4) session
        // before filling slots, so a part still in flight on the legacy
        // session holds its slot and is never duplicated on v2.
        session.getAllTasks { [weak self] tasks in
            guard let legacy else {
                Task { @MainActor in
                    self?.applyClaimedTasks(tasks, reason: reason)
                }
                return
            }
            legacy.getAllTasks { legacyTasks in
                Task { @MainActor in
                    self?.applyClaimedTasks(tasks + legacyTasks,
                                            reason: reason)
                }
            }
        }
    }

    private func applyClaimedTasks(_ tasks: [URLSessionTask], reason: ClaimReason) {
        didClaimTasks = true
        let completedNumbers = Set(job?.completed.map(\.number) ?? [])
        for task in tasks {
            guard let uploadTask = task as? URLSessionUploadTask,
                  let parsed = BackgroundSessionDelegate
                    .parseTaskDescription(task.taskDescription) else { continue }
            let usable = job != nil
                && job?.halted != true
                && parsed.generation == currentGeneration
                && !completedNumbers.contains(parsed.part)
                && (task.state == .running || task.state == .suspended)
            if usable {
                activeParts[parsed.part] = parsed.generation
                activeTasks[parsed.part] = uploadTask
                if let job {
                    inFlight[parsed.part] = min(task.countOfBytesSent,
                                                 job.sizeOfPart(parsed.part))
                }
            } else if task.state == .completed, job != nil,
                      job?.halted != true,
                      parsed.generation == currentGeneration,
                      !completedNumbers.contains(parsed.part) {
                // Finished on the server side, completion callback not yet
                // delivered: hold the slot so fillSlots cannot enqueue a
                // duplicate of this part. The callback clears it.
                activeParts[parsed.part] = parsed.generation
            } else if task.state == .running || task.state == .suspended {
                // Stray task: no job, halted job, or stale generation.
                task.cancel()
                Self.deletePartFile(number: parsed.part, generation: parsed.generation)
            }
        }
        if !activeParts.isEmpty, job != nil {
            isUploading = true
            if statusText.isEmpty || statusText.hasPrefix("有未完成的上传") {
                statusText = "后台上传中（共 \(totalParts) 片，并发 \(Self.maxConcurrentParts)），锁屏/切后台会继续"
            }
            speedSamples = [(Date(), sentBytes)]
            refreshSentBytes()
        }
        // Cold launch alone never auto-starts an upload (e.g. after the
        // user swiped the app away). A background-session wake, a fill
        // deferred until claiming finished, or returning to the foreground
        // with an upload already running may top up the slots.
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

    /// Picker is the AppFiles implementation (`asCopy: true`, multi-select):
    /// the system copies picked files into our sandbox. This app uploads a
    /// single file, so only the first pick is kept and the extra sandbox
    /// copies are deleted right away. The kept copy lives until the upload
    /// completes, the job is cancelled, or a new selection replaces it;
    /// pause/failure keep it for resume. Only copies inside our own sandbox
    /// are ever deleted, never the user's original file.
    func selectFiles(_ urls: [URL]) {
        guard let url = urls.first else { return }
        // Never move/delete/replace the source copy while parts are
        // preparing or uploading from it.
        if isUploading || !activeParts.isEmpty {
            urls.forEach { Self.deleteSandboxCopy($0) }
            statusText = "上传进行中，不能重新选择文件；先暂停再重新选择"
            return
        }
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

    nonisolated static func isSandboxCopy(_ url: URL) -> Bool {
        url.path.hasPrefix(NSHomeDirectory() + "/")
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
        // Sandbox copies need no security-scoped access; starting/stopping
        // it concurrently from several prepares on the same URL can
        // unbalance the access count and make opens fail.
        if !Self.isSandboxCopy(url),
           url.startAccessingSecurityScopedResource() {
            accessingURL = url
        }
        updateDiagnostics()
    }

    private func stopAccessing() {
        accessingURL?.stopAccessingSecurityScopedResource()
        accessingURL = nil
    }

    private func makeBookmark(_ url: URL) -> Data? {
        let started = !Self.isSandboxCopy(url)
            && url.startAccessingSecurityScopedResource()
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
        // 1.4 migration: move an existing job's picker copy out of the
        // Inbox into our own source directory and lower its data
        // protection, so a locked device can still read it in the
        // background. Job progress/uploadID/completed parts are untouched.
        // 1.6: never move the source while parts are preparing/uploading
        // from the old path — parallel prepares captured that path and
        // would fail to open it. Adopt only when nothing is active.
        let sourceInUse = isUploading || !activeParts.isEmpty
            || !prepareQueue.isEmpty || preparingCount > 0
        let adopted = sourceInUse ? url : Self.adoptSourceCopy(url)
        setSelected(url: adopted, size: job.fileSize, displayName: job.fileName)
        needsReselect = false
        if stale || adopted.path != url.path, var j = self.job {
            j.bookmarkData = makeBookmark(adopted)
            self.job = j
            saveJob()
        }
        return adopted
    }

    static func fileSize(of url: URL) -> Int64? {
        let started = !isSandboxCopy(url)
            && url.startAccessingSecurityScopedResource()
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
        requestNotificationPermission()
        if var job {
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
            // A manual continue gets a fresh retry budget and a new
            // generation, so callbacks from previously cancelled tasks
            // are ignored.
            job.attempts = [:]
            job.prepareAttempts = [:]
            job.consecutivePrepareFailures = 0
            deferredPrepareUntil = [:]
            job.halted = false
            job.generation = (job.generation ?? 0) + 1
            self.job = job
            saveJob()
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
        // New jobs only (an existing job keeps its persisted partSize):
        // bigger parts for big files cut per-part overhead. >=4GiB ->
        // 64MiB/part (20GiB -> ~320 parts), >=1GiB -> 32MiB/part, else
        // at least 16MiB; always at most 9000 parts.
        let mib: Int64 = 1024 * 1024
        let gib: Int64 = 1024 * mib
        let floor: Int64 = selectedSize >= 4 * gib ? 64 * mib
            : selectedSize >= gib ? 32 * mib : 16 * mib
        var partSize = max(floor, (selectedSize + 8999) / 9000)
        partSize = ((partSize + mib - 1) / mib) * mib
        job = UploadJob(key: key, fileName: name, fileSize: selectedSize,
                        partSize: partSize, uploadID: nil, completed: [],
                        bucket: config.bucket, accountID: config.accountID,
                        bookmarkData: makeBookmark(url), createdAt: Date(),
                        attempts: [:], generation: 1, halted: false)
        saveJob()
        sentBytes = 0
        run(config: config)
    }

    func pause() {
        guard isUploading else { return }
        if completing {
            statusText = "正在合并分片，无法暂停，马上就好"
            return
        }
        stopIntent = .pause
        haltUploading()
        runTask?.cancel()
        statusText = "已暂停，进度已保存，可继续上传"
    }

    func cancelJob(config: R2Config) {
        if completing {
            statusText = "正在合并分片，无法取消，马上就好"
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
            // Re-read: the uploadId may have been created while cancelling.
            guard let job = self.job else { return }
            if let uploadID = job.uploadID {
                do {
                    let client = R2Client(config: config.trimmed)
                    try await client.abortMultipartUpload(key: job.key, uploadID: uploadID)
                } catch {
                    if var retained = self.job {
                        retained.halted = true
                        self.job = retained
                        self.saveJob()
                    }
                    self.errorText = "取消服务器分片失败，未完成任务已保留，可再点取消重试："
                        + ((error as? R2Error)?.message ?? error.localizedDescription)
                    return
                }
            }
            self.clearJob()
            self.statusText = "已取消，未完成任务已清除"
        }
    }

    /// Stop all background part tasks and mark the job halted. Completed
    /// parts stay recorded; in-flight part files are deleted. Generation
    /// bump makes the cancelled tasks' callbacks no-ops.
    private func haltUploading() {
        if var job {
            job.halted = true
            job.generation = (job.generation ?? 0) + 1
            self.job = job
            saveJob()
        }
        for task in activeTasks.values { task.cancel() }
        activeTasks = [:]
        activeParts = [:]
        prepareQueue = []
        deferredPrepareUntil = [:]
        inFlight = [:]
        Self.deleteAllPartFiles()
        isUploading = false
        speedBytesPerSec = 0
        etaSeconds = nil
        refreshSentBytes()
    }

    private func clearJob() {
        // Only reached on cancel, after any running upload has stopped.
        let copyURL = selectedURL
        job = nil
        Self.deleteJobFile()
        Self.deleteAllPartFiles()
        activeParts = [:]
        activeTasks = [:]
        inFlight = [:]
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

    // MARK: - Control plane (foreground / assertion)

    private func run(config: R2Config) {
        stopIntent = .none
        isUploading = true
        ensureBackgroundSession()
        runTask = Task { [weak self] in
            await self?.executeControl(config: config)
        }
    }

    /// Create/align the multipart session, then hand the parts to the
    /// background session and return. Completion of the whole upload is
    /// driven by delegate callbacks, not by this task.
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
                    refreshSentBytes()
                } catch let err as R2Error where err.code == "NoSuchUpload" {
                    guard generation == currentGeneration, self.job != nil else { return }
                    statusText = "服务器上的分片会话已失效，重新开始分片上传"
                    job = self.job ?? job
                    job.uploadID = nil
                    job.completed = []
                    self.job = job
                    saveJob()
                    refreshSentBytes()
                }
            }
            if job.uploadID == nil {
                statusText = "创建分片上传…"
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
                : "后台上传中（共 \(job.totalParts) 片，并发 \(Self.maxConcurrentParts)），锁屏/切后台会继续"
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
                    }
                    sendNotification(title: "R2上传失败",
                                     body: "\(job.fileName)：\(message)")
                }
            }
            isUploading = false
            saveJob()
            refreshSentBytes()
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
        isUploading = false
        completing = false
        self.job = nil
        Self.deleteJobFile()
        Self.deleteAllPartFiles()
        activeParts = [:]
        activeTasks = [:]
        inFlight = [:]
        selectedURL = nil
        selectedName = nil
        selectedSize = 0
        stopAccessing()
        if let copyURL { Self.deleteSandboxCopy(copyURL) }
        sendNotification(title: "R2上传完成",
                         body: "\(job.fileName)（\(Self.formatBytes(job.fileSize))）已传到桶 \(job.bucket)")
    }

    // MARK: - Background part scheduling

    private func missingParts() -> [Int] {
        guard let job else { return [] }
        let done = Set(job.completed.map(\.number))
        return (1...job.totalParts).filter { !done.contains($0) }
    }

    /// Credentials from the Keychain, bucket/account pinned to the job, so
    /// a system background wake can keep uploading without UI parameters.
    private func currentConfigForJob() -> R2Config? {
        var config = R2Config.load().trimmed
        if let job {
            config.bucket = job.bucket
            config.accountID = job.accountID
        }
        guard !config.accessKeyID.isEmpty, !config.secretAccessKey.isEmpty,
              !config.bucket.isEmpty, !config.accountID.isEmpty else { return nil }
        return config
    }

    private func fillSlots() {
        guard let job, job.halted != true, job.uploadID != nil,
              stopIntent == .none, !completing else { return }
        guard didClaimTasks else {
            // Don't enqueue on top of unclaimed tasks from a previous
            // launch; claiming will call back into fillSlots.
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
        let now = Date()
        var filled = false
        for number in missing {
            if activeParts.count >= Self.maxConcurrentParts { break }
            if activeParts[number] != nil { continue }
            // A part waiting out a prepare backoff does not hold a slot;
            // later missing parts upload meanwhile.
            if let until = deferredPrepareUntil[number], until > now {
                continue
            }
            deferredPrepareUntil[number] = nil
            activeParts[number] = currentGeneration
            filled = true
            schedulePrepare(part: number, generation: currentGeneration)
        }
        if !filled, activeParts.isEmpty,
           let nextRetry = deferredPrepareUntil.values.min() {
            let wait = max(1, Int(nextRetry.timeIntervalSinceNow.rounded()))
            statusText = "分片准备失败，\(wait) 秒后自动重试（进度已保存）"
        }
    }

    /// Queue a part for slicing. At most maxConcurrentPrepares slices run
    /// at once (upload concurrency stays 8): 8 parallel 64MiB
    /// read+write+SHA256 jobs in a background wake was the fragile part.
    private func schedulePrepare(part number: Int, generation: Int) {
        if prepareQueue.contains(where: { $0.number == number
                                           && $0.generation == generation }) {
            return
        }
        prepareQueue.append((number: number, generation: generation))
        pumpPrepareQueue()
    }

    private func pumpPrepareQueue() {
        while preparingCount < Self.maxConcurrentPrepares,
              !prepareQueue.isEmpty {
            let next = prepareQueue.removeFirst()
            guard next.generation == currentGeneration,
                  job?.halted != true, stopIntent == .none,
                  activeParts[next.number] == next.generation else {
                continue
            }
            startPrepare(part: next.number, generation: next.generation)
        }
    }

    /// Slice one part to a temp file (streaming, hashing as we go), then
    /// enqueue it as a background upload task, freshly signed. The whole
    /// prepare+enqueue runs under a background-task assertion so a
    /// background wake has time to finish slicing 64MiB and enqueue.
    private func startPrepare(part number: Int, generation: Int) {
        guard let job, let uploadID = job.uploadID, let fileURL = selectedURL else {
            activeParts[number] = nil
            return
        }
        preparingCount += 1
        let assertionKey = "\(generation)-\(number)-\(UUID().uuidString)"
        beginPrepareAssertion(key: assertionKey)
        let offset = Int64(number - 1) * job.partSize
        let length = job.sizeOfPart(number)
        let partFile = Self.partFileURL(number: number, generation: generation)
        // Space pre-check with real numbers, before slicing.
        if let free = Self.freeSpaceBytes(), free < length + 64 * 1024 * 1024 {
            finishPrepare(part: number, generation: generation,
                          assertionKey: assertionKey,
                          result: .failure(R2Error(message:
                            "准备分片失败（建临时文件阶段）：剩余空间 "
                            + "\(Self.formatBytes(free))，第 \(number) 片需要 "
                            + "\(Self.formatBytes(length)) 加 64MiB 余量")))
            return
        }
        Task.detached(priority: .userInitiated) { [weak self] in
            let result: Result<String, Error>
            do {
                result = .success(try Self.preparePartFile(
                    source: fileURL, offset: offset,
                    length: length, destination: partFile))
            } catch {
                result = .failure(error)
            }
            await self?.finishPrepare(part: number, generation: generation,
                                      assertionKey: assertionKey,
                                      result: result,
                                      uploadID: uploadID,
                                      partFile: partFile, length: length)
        }
    }

    private func finishPrepare(part number: Int, generation: Int,
                               assertionKey: String,
                               result: Result<String, Error>,
                               uploadID: String? = nil,
                               partFile: URL? = nil, length: Int64 = 0) {
        preparingCount = max(0, preparingCount - 1)
        defer {
            endPrepareAssertion(key: assertionKey)
            pumpPrepareQueue()
        }
        switch result {
        case .success(let hash):
            guard let uploadID, let partFile else { return }
            enqueuePreparedPart(number: number, generation: generation,
                                uploadID: uploadID, partFile: partFile,
                                payloadHash: hash, length: length)
        case .failure(let error):
            let message = (error as? R2Error)?.message
                ?? error.localizedDescription
            handlePrepareFailure(part: number, generation: generation,
                                 message: message)
        }
    }

    private func beginPrepareAssertion(key: String) {
        let id = UIApplication.shared.beginBackgroundTask(
            withName: "com.sry.r2uploader.prepare") { [weak self] in
            Task { @MainActor in self?.endPrepareAssertion(key: key) }
        }
        if id != .invalid {
            prepareAssertions[key] = id
        }
    }

    private func endPrepareAssertion(key: String) {
        if let id = prepareAssertions.removeValue(forKey: key),
           id != .invalid {
            UIApplication.shared.endBackgroundTask(id)
        }
    }

    private func enqueuePreparedPart(number: Int, generation: Int, uploadID: String,
                                     partFile: URL, payloadHash: String, length: Int64) {
        guard generation == currentGeneration, var job, job.halted != true,
              stopIntent == .none, activeParts[number] == generation else {
            Self.deletePartFile(number: number, generation: generation)
            return
        }
        guard let config = currentConfigForJob() else {
            Self.deletePartFile(number: number, generation: generation)
            failUpload(message: "读不到已保存的密钥，请在设置里重新填写后点继续上传")
            return
        }
        ensureBackgroundSession()
        guard let session = bgSession else {
            Self.deletePartFile(number: number, generation: generation)
            failUpload(message: "后台上传会话创建失败，进度已保存，可继续上传")
            return
        }
        // A successful prepare clears the consecutive-failure streak and
        // the persisted last prepare error.
        job.consecutivePrepareFailures = 0
        job.prepareAttempts?[String(number)] = nil
        if job.lastPrepareError != nil {
            job.lastPrepareError = nil
            if errorText?.contains("准备") == true { errorText = nil }
        }
        // Count the attempt before enqueueing and persist it, so the retry
        // budget survives background relaunches.
        var attempts = job.attempts ?? [:]
        attempts[String(number)] = (attempts[String(number)] ?? 0) + 1
        job.attempts = attempts
        self.job = job
        saveJob()

        let request = R2Client(config: config).signedUploadPartRequest(
            key: job.key, uploadID: uploadID, number: number,
            payloadHash: payloadHash, contentLength: length)
        let task = session.uploadTask(with: request, fromFile: partFile)
        task.taskDescription = "part:\(number):\(generation)"
        activeTasks[number] = task
        isUploading = true
        task.resume()
        fillSlots()
    }

    /// One part failing to prepare must not halt the whole upload (the
    /// 1.5 logic did, after 3 retries): show the full error immediately,
    /// release the slot, defer only this part with growing backoff, and
    /// let other missing parts keep uploading. Halt only after many
    /// consecutive prepare failures, or when the source is gone.
    private func handlePrepareFailure(part number: Int, generation: Int,
                                      message: String) {
        guard generation == currentGeneration, activeParts[number] == generation else {
            Self.deletePartFile(number: number, generation: generation)
            return
        }
        Self.deletePartFile(number: number, generation: generation)
        activeParts[number] = nil
        inFlight[number] = nil

        var current = job
        let attempt = (current?.prepareAttempts?[String(number)] ?? 0) + 1
        var prepareAttempts = current?.prepareAttempts ?? [:]
        prepareAttempts[String(number)] = attempt
        current?.prepareAttempts = prepareAttempts
        let consecutive = (current?.consecutivePrepareFailures ?? 0) + 1
        current?.consecutivePrepareFailures = consecutive
        let fullMessage = "第 \(number) 片准备失败（第 \(attempt) 次，连续 \(consecutive) 次）：\(message)"
        current?.lastPrepareError = fullMessage
        if let current {
            job = current
            saveJob()
        }
        // Visible immediately, not only after the final retry.
        errorText = fullMessage
        updateDiagnostics()

        if job?.halted == true || stopIntent != .none { return }

        // Source confirmed gone: stop fast and ask for a re-select,
        // progress stays saved.
        if selectedURL == nil { resolveBookmark() }
        let sourceExists = selectedURL.map {
            FileManager.default.fileExists(atPath: $0.path)
        } ?? false
        if !sourceExists || message.contains("文件不存在") {
            needsReselect = true
            failUpload(message: fullMessage
                       + "。App 内的文件副本已不存在，请重新选择同一文件续传，进度已保存")
            return
        }
        if consecutive >= Self.maxConsecutivePrepareFailures {
            failUpload(message: fullMessage
                       + "。连续准备失败 \(consecutive) 次已停止，进度已保存，可点继续上传重试")
            return
        }
        // Defer only this part: 5s, 10s, 20s, 40s, then capped at 60s.
        let delay = min(60.0, 5.0 * pow(2.0, Double(min(attempt - 1, 4))))
        deferredPrepareUntil[number] = Date().addingTimeInterval(delay)
        statusText = "第 \(number) 片准备失败，\(Int(delay)) 秒后重试，其他分片继续上传"
        Task { [weak self] in
            try? await Task.sleep(nanoseconds: UInt64(delay * 1_000_000_000))
            guard let self, generation == self.currentGeneration,
                  self.job?.halted != true, self.stopIntent == .none else {
                return
            }
            self.fillSlots()
        }
        // Fill the freed slot with another missing part right away.
        fillSlots()
    }

    private func handlePartProgress(part number: Int, generation: Int, sent: Int64) {
        guard generation == currentGeneration, let job,
              activeParts[number] == generation else { return }
        inFlight[number] = min(sent, job.sizeOfPart(number))
        refreshSentBytes()
    }

    private func handlePartComplete(part number: Int, generation: Int,
                                    status: Int?, etag: String?,
                                    body: Data, error: Error?) {
        // Late callback from a paused/cancelled/halted generation: ignore,
        // apart from cleaning its temp file.
        guard generation == currentGeneration, var job, job.halted != true,
              stopIntent == .none else {
            Self.deletePartFile(number: number, generation: generation)
            return
        }
        if activeParts[number] == generation {
            activeParts[number] = nil
        }
        activeTasks[number] = nil
        inFlight[number] = nil
        Self.deletePartFile(number: number, generation: generation)

        if error == nil, status == 200, let etag, !etag.isEmpty {
            if !job.completed.contains(where: { $0.number == number }) {
                job.completed.append(PartRecord(number: number, etag: etag))
                job.completed.sort { $0.number < $1.number }
            }
            job.attempts?[String(number)] = nil
            job.consecutivePrepareFailures = 0
            self.job = job
            saveJob()
            refreshSentBytes()
            fillSlots()
            return
        }

        // Failure. A cancelled task here means the system stopped it
        // (e.g. the user swiped the app away): keep progress and wait for
        // a manual continue instead of auto-retrying.
        if let urlError = error as? URLError, urlError.code == .cancelled {
            if var current = self.job {
                current.halted = true
                self.job = current
                saveJob()
            }
            if activeParts.isEmpty {
                isUploading = false
                statusText = "上传已停止（App 被划掉或系统取消），进度已保存，点继续上传续传"
            }
            refreshSentBytes()
            return
        }

        let failure: R2Error
        let retryable: Bool
        if let status {
            failure = R2Client.errorFrom(status: status, body: body,
                                         context: "第 \(number) 片上传")
            retryable = failure.isRetryable
                || (status == 403 && Self.isClockSkewCode(failure.code))
                || (error == nil && status == 200) // 200 without ETag
        } else {
            failure = R2Error(message: "第 \(number) 片上传失败："
                              + (error?.localizedDescription ?? "无 HTTP 响应"))
            retryable = true
        }

        let attempts = job.attempts?[String(number)] ?? 0
        if retryable, attempts < Self.maxPartAttempts {
            // Keep the slot during backoff; re-slice and re-sign on retry.
            activeParts[number] = generation
            statusText = "第 \(number) 片失败，\(attempts)/\(Self.maxPartAttempts) 次后重试…"
            let backoff = UInt64(1 << max(0, attempts - 1)) // 1, 2, 4, 8 s
            Task { [weak self] in
                try? await Task.sleep(nanoseconds: backoff * 1_000_000_000)
                guard let self, generation == self.currentGeneration,
                      self.job?.halted != true, self.stopIntent == .none,
                      self.activeParts[number] == generation else { return }
                self.schedulePrepare(part: number, generation: generation)
            }
            refreshSentBytes()
            return
        }
        failUpload(message: failure.message
                   + (retryable ? "（已重试 \(attempts) 次）" : ""))
    }

    private static func isClockSkewCode(_ code: String?) -> Bool {
        guard let code else { return false }
        return code == "RequestTimeTooSkewed"
            || code == "SignatureDoesNotMatch"
            || code == "RequestExpired"
            || code == "ExpiredToken"
    }

    /// Non-retryable part failure: stop everything, keep completed parts.
    private func failUpload(message: String) {
        let fileName = job?.fileName ?? ""
        haltUploading()
        errorText = message
        statusText = "上传中断，进度已保存，可继续上传"
        if !fileName.isEmpty {
            sendNotification(title: "R2上传失败", body: "\(fileName)：\(message)")
        }
    }

    // MARK: - Complete (assertion-wrapped)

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
        beginAssertion()
        completeTask = Task { [weak self] in
            await self?.executeComplete(config: config, generation: generation)
        }
    }

    private func executeComplete(config: R2Config, generation: Int) async {
        defer {
            completeTask = nil
            endAssertion()
        }
        guard let job, let uploadID = job.uploadID else {
            completing = false
            isUploading = false
            return
        }
        let client = R2Client(config: config)
        do {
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
            guard generation == currentGeneration, self.job != nil else {
                completing = false
                return
            }
            finishSuccess(job: job)
        } catch {
            completing = false
            isUploading = false
            // All parts are on the server; only the merge failed. Keep the
            // job (missing parts = none) so 继续 retries just the merge.
            if var current = self.job {
                current.halted = true
                self.job = current
                saveJob()
            }
            let message = (error as? R2Error)?.message ?? error.localizedDescription
            errorText = "分片已全部传完，但合并失败：\(message)"
            statusText = "回到 App 点「继续上传」完成合并，不用重传"
            sendNotification(title: "R2上传合并失败",
                             body: "\(job.fileName)：分片已传完，打开 App 点继续完成合并")
            refreshSentBytes()
        }
    }

    private func beginAssertion() {
        endAssertion()
        assertionID = UIApplication.shared.beginBackgroundTask(
            withName: "com.sry.r2uploader.complete") { [weak self] in
            Task { @MainActor in self?.endAssertion() }
        }
    }

    private func endAssertion() {
        if assertionID != .invalid {
            UIApplication.shared.endBackgroundTask(assertionID)
            assertionID = .invalid
        }
    }

    // MARK: - Notifications

    private func requestNotificationPermission() {
        UNUserNotificationCenter.current()
            .requestAuthorization(options: [.alert, .sound]) { _, _ in }
    }

    private func sendNotification(title: String, body: String) {
        let content = UNMutableNotificationContent()
        content.title = title
        content.body = body
        content.sound = .default
        let request = UNNotificationRequest(
            identifier: "r2uploader-\(UUID().uuidString)",
            content: content, trigger: nil)
        UNUserNotificationCenter.current().add(request)
    }

    // MARK: - Progress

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

    // MARK: - Part file IO (off the main actor)

    // MARK: - Data protection (locked-device background access)
    //
    // The picker hands us its copy in a system Inbox location whose data
    // protection can make it unreadable once the device locks: parts 1-35
    // uploaded fine, then preparing part 36 in a background wake failed to
    // open the source and halted the upload. Everything the background
    // path touches (source copy, part temp files, job.json and their
    // directories) therefore lives under Application Support/R2Uploader
    // with .completeUntilFirstUserAuthentication — readable after the
    // first unlock following a reboot, including while locked. Never
    // .none. Keychain credentials are already AfterFirstUnlock.

    nonisolated static var r2Directory: URL {
        let base = FileManager.default.urls(for: .applicationSupportDirectory,
                                            in: .userDomainMask).first!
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
            ofItemAtPath: url.path)
    }

    private nonisolated static let ensuredDirectoryLock = NSLock()
    private nonisolated(unsafe) static var ensuredDirectoryPaths: Set<String> = []

    /// Create + protect a directory once per launch. partFileURL() used
    /// to call this on every part, so 8 parallel prepares kept
    /// re-creating the directory and rewriting its attributes.
    @discardableResult
    nonisolated static func ensureProtectedDirectory(_ dir: URL) -> URL {
        ensuredDirectoryLock.lock()
        defer { ensuredDirectoryLock.unlock() }
        if ensuredDirectoryPaths.contains(dir.path),
           FileManager.default.fileExists(atPath: dir.path) {
            return dir
        }
        try? FileManager.default.createDirectory(
            at: dir, withIntermediateDirectories: true,
            attributes: [.protectionKey:
                            FileProtectionType.completeUntilFirstUserAuthentication])
        applyBackgroundProtection(r2Directory)
        applyBackgroundProtection(dir)
        ensuredDirectoryPaths.insert(dir.path)
        return dir
    }

    nonisolated static func protectionDescription(_ url: URL?) -> String {
        guard let url else { return "无" }
        let attrs = try? FileManager.default.attributesOfItem(atPath: url.path)
        let protection = attrs?[.protectionKey] as? FileProtectionType
        return protection?.rawValue ?? "未知"
    }

    nonisolated static func freeSpaceBytes() -> Int64? {
        let values = try? r2Directory.resourceValues(
            forKeys: [.volumeAvailableCapacityForImportantUsageKey])
        if let capacity = values?.volumeAvailableCapacityForImportantUsage {
            return capacity
        }
        let attrs = try? FileManager.default.attributesOfFileSystem(
            forPath: NSHomeDirectory())
        return (attrs?[.systemFreeSize] as? NSNumber)?.int64Value
    }

    /// Read back the actual protection classes so a failure screenshot
    /// shows whether completeUntilFirstUserAuthentication really stuck.
    func updateDiagnostics() {
        var pieces: [String] = []
        if let selectedURL {
            pieces.append("源文件保护 \(Self.protectionDescription(selectedURL))")
        }
        pieces.append("任务文件保护 \(Self.protectionDescription(Self.jobFileURL))")
        if let free = Self.freeSpaceBytes() {
            pieces.append("剩余空间 \(Self.formatBytes(free))")
        }
        diagnosticText = "诊断：" + pieces.joined(separator: "；")
    }

    /// Move a sandbox picker copy into source/ (same-volume rename, no
    /// second copy of a 16GB file) and lower its protection. On any
    /// failure the copy stays where it is, with protection lowered in
    /// place. Only copies inside our own sandbox are ever moved; the
    /// user's original file is never touched.
    nonisolated static func adoptSourceCopy(_ url: URL) -> URL {
        guard isSandboxCopy(url) else { return url }
        let dir = ensureProtectedDirectory(sourceDirectory)
        if url.deletingLastPathComponent().path == dir.path {
            applyBackgroundProtection(url)
            return url
        }
        let destination = dir.appendingPathComponent(url.lastPathComponent)
        // A stale copy from a previous selection/job may sit at the
        // destination; the freshly validated copy replaces it.
        if destination.path != url.path {
            try? FileManager.default.removeItem(at: destination)
        }
        do {
            try FileManager.default.moveItem(at: url, to: destination)
            applyBackgroundProtection(destination)
            return destination
        } catch {
            applyBackgroundProtection(url)
            return url
        }
    }

    static func partFileURL(number: Int, generation: Int) -> URL {
        ensureProtectedDirectory(partsDirectory)
            .appendingPathComponent("part-\(generation)-\(number).bin")
    }

    static func deletePartFile(number: Int, generation: Int) {
        try? FileManager.default.removeItem(
            at: partFileURL(number: number, generation: generation))
    }

    static func deleteAllPartFiles() {
        let dir = ensureProtectedDirectory(partsDirectory)
        if let names = try? FileManager.default.contentsOfDirectory(atPath: dir.path) {
            for name in names {
                try? FileManager.default.removeItem(at: dir.appendingPathComponent(name))
            }
        }
    }

    /// Stream-copy one part slice to its temp file in 4MB chunks, hashing
    /// incrementally. Returns the hex SHA256 for SigV4. Never holds the
    /// whole part in memory.
    nonisolated static func preparePartFile(source: URL, offset: Int64,
                                            length: Int64,
                                            destination: URL) throws -> String {
        // The source is our own sandbox copy: no security-scoped access
        // needed, and concurrent start/stop on the same URL from several
        // prepares can unbalance the access count and fail opens.
        let started = !isSandboxCopy(source)
            && source.startAccessingSecurityScopedResource()
        defer { if started { source.stopAccessingSecurityScopedResource() } }
        let reader: FileHandle
        do {
            reader = try FileHandle(forReadingFrom: source)
        } catch {
            let nsError = error as NSError
            let exists = FileManager.default.fileExists(atPath: source.path)
            throw R2Error(message: "准备失败（打开源阶段）：无法打开 \(source.lastPathComponent)"
                          + "（\(exists ? "文件存在，可能是锁屏数据保护/权限" : "文件不存在")"
                          + "，保护等级 \(protectionDescription(source))"
                          + "，\(nsError.domain) \(nsError.code)）")
        }
        defer { try? reader.close() }
        do {
            try reader.seek(toOffset: UInt64(offset))
        } catch {
            let nsError = error as NSError
            throw R2Error(message: "准备失败（定位源阶段）：定位 \(source.lastPathComponent) "
                          + "第 \(offset) 字节失败（\(nsError.domain) \(nsError.code)）")
        }
        ensureProtectedDirectory(destination.deletingLastPathComponent())
        try? FileManager.default.removeItem(at: destination)
        let writer: FileHandle
        do {
            guard FileManager.default.createFile(
                atPath: destination.path, contents: nil,
                attributes: [.protectionKey:
                                FileProtectionType.completeUntilFirstUserAuthentication])
            else {
                throw R2Error(message: "准备失败（建临时文件阶段）：创建分片临时文件失败"
                              + "（剩余空间 \(freeSpaceBytes().map { formatBytes($0) } ?? "未知")"
                              + "，本片需要 \(formatBytes(length))）")
            }
            applyBackgroundProtection(destination)
            writer = try FileHandle(forWritingTo: destination)
        } catch let err as R2Error {
            throw err
        } catch {
            let nsError = error as NSError
            throw R2Error(message: "准备失败（建临时文件阶段）：\(nsError.domain) "
                          + "\(nsError.code)，剩余空间 "
                          + "\(freeSpaceBytes().map { formatBytes($0) } ?? "未知")"
                          + "，本片需要 \(formatBytes(length))")
        }
        defer { try? writer.close() }
        var hasher = SHA256()
        var remaining = length
        while remaining > 0 {
            let chunk: Data
            do {
                chunk = try reader.read(
                    upToCount: Int(min(Int64(4 * 1024 * 1024), remaining))) ?? Data()
            } catch {
                let nsError = error as NSError
                try? FileManager.default.removeItem(at: destination)
                throw R2Error(message: "准备失败（读源阶段）：读 \(source.lastPathComponent) "
                              + "失败（\(nsError.domain) \(nsError.code)）")
            }
            if chunk.isEmpty { break }
            hasher.update(data: chunk)
            do {
                try writer.write(contentsOf: chunk)
            } catch {
                let nsError = error as NSError
                try? FileManager.default.removeItem(at: destination)
                throw R2Error(message: "准备失败（写临时文件阶段）：\(nsError.domain) "
                              + "\(nsError.code)，剩余空间 "
                              + "\(freeSpaceBytes().map { formatBytes($0) } ?? "未知")"
                              + "，本片需要 \(formatBytes(length))")
            }
            remaining -= Int64(chunk.count)
        }
        guard remaining == 0 else {
            try? FileManager.default.removeItem(at: destination)
            throw R2Error(message: "准备失败（读源阶段）：第 \(offset) 字节处只读到 \(length - remaining)/\(length) 字节，文件可能已变化")
        }
        return hasher.finalize().map { String(format: "%02x", $0) }.joined()
    }

    // MARK: - Job persistence

    private static var jobFileURL: URL {
        ensureProtectedDirectory(r2Directory)
            .appendingPathComponent("job.json")
    }

    private func saveJob() {
        guard let job else { return }
        if let data = try? JSONEncoder().encode(job) {
            // .atomic writes via a temp file in the same (protected)
            // directory; set the class explicitly on the result too, so
            // background wakes can read/write it while locked.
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

    nonisolated static func formatBytes(_ bytes: Int64) -> String {
        ByteCountFormatter.string(fromByteCount: bytes, countStyle: .file)
    }

    nonisolated static func formatDuration(_ seconds: Double) -> String {
        let total = Int(seconds.rounded())
        if total < 60 { return "\(total) 秒" }
        if total < 3600 { return "\(total / 60) 分 \(total % 60) 秒" }
        return "\(total / 3600) 小时 \((total % 3600) / 60) 分"
    }
}
