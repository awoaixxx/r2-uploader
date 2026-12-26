import Foundation
import UIKit
import Combine
import UserNotifications

struct LocalDownload: Identifiable, Equatable {
    var url: URL
    var fileName: String
    var size: Int64
    var modifiedAt: Date

    var id: String { url.path }
}

/// Delegate for the background download URLSession.
/// Moves the finished temp file into `downloads/` synchronously inside
/// `didFinishDownloadingTo`, because iOS deletes `location` once it returns.
final class BackgroundDownloadDelegate: NSObject, URLSessionDownloadDelegate, @unchecked Sendable {
    var onProgress: (@Sendable (Int64, Int64) -> Void)?
    var onFileSaved: (@Sendable (String, URL, Int64) -> Void)?
    var onHttpError: (@Sendable (String, Int, Data) -> Void)?
    var onComplete: (@Sendable (String, Error?, Data?) -> Void)?
    var onFinishEvents: (@Sendable (String) -> Void)?

    private let lock = NSLock()
    private var lastReportedBytes: [Int: Int64] = [:]
    private var savedTasks: Set<Int> = []
    private var failedHttpTasks: Set<Int> = []

    func urlSession(
        _ session: URLSession,
        downloadTask: URLSessionDownloadTask,
        didWriteData bytesWritten: Int64,
        totalBytesWritten: Int64,
        totalBytesExpectedToWrite: Int64
    ) {
        lock.lock()
        let last = lastReportedBytes[downloadTask.taskIdentifier] ?? 0
        let shouldReport = (totalBytesWritten - last >= 256 * 1024)
            || (totalBytesExpectedToWrite > 0 && totalBytesWritten == totalBytesExpectedToWrite)
        if shouldReport {
            lastReportedBytes[downloadTask.taskIdentifier] = totalBytesWritten
        }
        lock.unlock()
        if shouldReport {
            onProgress?(totalBytesWritten, totalBytesExpectedToWrite)
        }
    }

    func urlSession(
        _ session: URLSession,
        downloadTask: URLSessionDownloadTask,
        didFinishDownloadingTo location: URL
    ) {
        let key = downloadTask.taskDescription ?? ""
        let http = downloadTask.response as? HTTPURLResponse
        let status = http?.statusCode ?? 200

        if !(200...299).contains(status) {
            let body: Data
            if let attrs = try? FileManager.default.attributesOfItem(atPath: location.path),
               let size = attrs[.size] as? NSNumber,
               size.int64Value <= 64 * 1024,
               let data = try? Data(contentsOf: location) {
                body = data
            } else {
                body = Data()
            }
            lock.lock()
            failedHttpTasks.insert(downloadTask.taskIdentifier)
            lock.unlock()
            onHttpError?(key, status, body)
            return
        }

        let rawName = (key as NSString).lastPathComponent
        let safeName = rawName.isEmpty ? "downloaded-file" : rawName
        let dir = DownloadEngine.ensureDownloadsDirectory()
        let destination = dir.appendingPathComponent(safeName)

        do {
            if FileManager.default.fileExists(atPath: destination.path) {
                try FileManager.default.removeItem(at: destination)
            }
            try FileManager.default.moveItem(at: location, to: destination)
            UploadEngine.applyBackgroundProtection(destination)
            let attrs = try? FileManager.default.attributesOfItem(atPath: destination.path)
            let size = (attrs?[.size] as? NSNumber)?.int64Value ?? 0
            lock.lock()
            savedTasks.insert(downloadTask.taskIdentifier)
            lock.unlock()
            onFileSaved?(key, destination, size)
        } catch {
            lock.lock()
            failedHttpTasks.insert(downloadTask.taskIdentifier)
            lock.unlock()
            onHttpError?(key, 0, Data(error.localizedDescription.utf8))
        }
    }

    func urlSession(
        _ session: URLSession,
        task: URLSessionTask,
        didCompleteWithError error: Error?
    ) {
        lock.lock()
        lastReportedBytes.removeValue(forKey: task.taskIdentifier)
        let wasSaved = savedTasks.remove(task.taskIdentifier) != nil
        let hadHttpError = failedHttpTasks.remove(task.taskIdentifier) != nil
        lock.unlock()

        if wasSaved && error == nil {
            onComplete?(task.taskDescription ?? "", nil, nil)
            return
        }
        if hadHttpError {
            return
        }
        let resumeData = (error as NSError?)?.userInfo[NSURLSessionDownloadTaskResumeData] as? Data
        onComplete?(task.taskDescription ?? "", error, resumeData)
    }

    func urlSessionDidFinishEvents(forBackgroundURLSession session: URLSession) {
        if let id = session.configuration.identifier {
            onFinishEvents?(id)
        }
    }
}

/// Stability-first background downloader for objects stored in Cloudflare R2.
/// Streams directly to `Application Support/R2Uploader/downloads/` so multi-GB
/// files never load into memory and persist across background suspensions.
@MainActor
final class DownloadEngine: ObservableObject {
    static let shared = DownloadEngine()
    static let backgroundSessionID = "com.sry.r2uploader.dl.v1"

    @Published var isDownloading = false
    @Published var isPaused = false
    @Published var currentKey: String?
    @Published var currentFileName: String?
    @Published var downloadedBytes: Int64 = 0
    @Published var totalBytes: Int64 = 0
    @Published var speedBytesPerSec: Double = 0
    @Published var etaSeconds: Double?
    @Published var statusText = ""
    @Published var errorText: String?
    @Published var localFiles: [LocalDownload] = []

    var progress: Double {
        guard totalBytes > 0 else { return 0 }
        return min(1, Double(downloadedBytes) / Double(totalBytes))
    }

    private var bgSession: URLSession?
    private var bgDelegate: BackgroundDownloadDelegate?
    private var activeTask: URLSessionDownloadTask?
    private var resumeData: Data?
    private var backgroundCompletionHandlers: [String: () -> Void] = [:]
    private var speedSamples: [(Date, Int64)] = []
    private var userInitiatedPause = false

    init() {
        ensureBackgroundSession()
        refreshLocalFiles()
    }

    // MARK: - Storage

    nonisolated static var downloadsDirectory: URL {
        UploadEngine.r2Directory.appendingPathComponent("downloads", isDirectory: true)
    }

    @discardableResult
    nonisolated static func ensureDownloadsDirectory() -> URL {
        UploadEngine.ensureProtectedDirectory(downloadsDirectory)
    }

    func refreshLocalFiles() {
        let dir = Self.ensureDownloadsDirectory()
        guard let names = try? FileManager.default.contentsOfDirectory(atPath: dir.path) else {
            localFiles = []
            return
        }
        var items: [LocalDownload] = []
        for name in names where !name.hasPrefix(".") {
            let url = dir.appendingPathComponent(name)
            var isDir: ObjCBool = false
            guard FileManager.default.fileExists(atPath: url.path, isDirectory: &isDir),
                  !isDir.boolValue,
                  let attrs = try? FileManager.default.attributesOfItem(atPath: url.path),
                  let size = (attrs[.size] as? NSNumber)?.int64Value else { continue }
            let mod = (attrs[.modificationDate] as? Date) ?? Date.distantPast
            items.append(LocalDownload(url: url, fileName: name, size: size, modifiedAt: mod))
        }
        localFiles = items.sorted { $0.modifiedAt > $1.modifiedAt }
    }

    func deleteLocalFile(_ file: LocalDownload) {
        try? FileManager.default.removeItem(at: file.url)
        refreshLocalFiles()
    }

    // MARK: - Background session

    func ensureBackgroundSession() {
        guard bgSession == nil else { return }
        let config = URLSessionConfiguration.background(withIdentifier: Self.backgroundSessionID)
        config.sessionSendsLaunchEvents = true
        config.isDiscretionary = false
        config.waitsForConnectivity = true
        config.timeoutIntervalForRequest = 120
        config.timeoutIntervalForResource = 24 * 3600
        config.httpMaximumConnectionsPerHost = 2

        let delegate = BackgroundDownloadDelegate()
        delegate.onProgress = { [weak self] written, expected in
            Task { @MainActor in
                self?.handleProgress(written: written, expected: expected)
            }
        }
        delegate.onFileSaved = { [weak self] key, url, size in
            Task { @MainActor in
                self?.handleFileSaved(key: key, url: url, size: size)
            }
        }
        delegate.onHttpError = { [weak self] key, status, body in
            Task { @MainActor in
                self?.handleHttpError(key: key, status: status, body: body)
            }
        }
        delegate.onComplete = { [weak self] key, error, resumeData in
            Task { @MainActor in
                self?.handleComplete(key: key, error: error, resumeData: resumeData)
            }
        }
        delegate.onFinishEvents = { [weak self] identifier in
            Task { @MainActor in
                self?.handleBackgroundEventsFinished(identifier: identifier)
            }
        }

        let queue = OperationQueue()
        queue.maxConcurrentOperationCount = 1
        queue.name = "com.sry.r2uploader.dl-delegate"

        bgDelegate = delegate
        bgSession = URLSession(configuration: config, delegate: delegate, delegateQueue: queue)
    }

    func noteBackgroundWake(identifier: String, completionHandler: @escaping () -> Void) {
        backgroundCompletionHandlers[identifier] = completionHandler
        ensureBackgroundSession()
        if identifier != Self.backgroundSessionID {
            handleBackgroundEventsFinished(identifier: identifier)
        }
    }

    private func handleBackgroundEventsFinished(identifier: String) {
        Task { @MainActor [weak self] in
            try? await Task.sleep(nanoseconds: 250_000_000)
            guard let self else { return }
            if let handler = self.backgroundCompletionHandlers.removeValue(forKey: identifier) {
                handler()
            }
        }
    }

    // MARK: - Actions

    func startDownload(key: String, expectedSize: Int64? = nil, config: R2Config) {
        let trimmedKey = key.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !trimmedKey.isEmpty else {
            errorText = "请输入或选择要下载的文件 Key"
            return
        }
        let cfg = config.trimmed
        guard cfg.isComplete else {
            errorText = "请先在设置里填好 R2 配置"
            return
        }

        // Cancel any previous download cleanly.
        userInitiatedPause = false
        activeTask?.cancel()
        activeTask = nil
        resumeData = nil

        ensureBackgroundSession()
        guard let session = bgSession else {
            errorText = "创建后台下载会话失败"
            return
        }

        currentKey = trimmedKey
        currentFileName = (trimmedKey as NSString).lastPathComponent
        downloadedBytes = 0
        totalBytes = expectedSize ?? 0
        speedBytesPerSec = 0
        etaSeconds = nil
        errorText = nil
        isPaused = false
        isDownloading = true
        statusText = "正在连接并下载 \(currentFileName ?? trimmedKey)…"
        speedSamples = [(Date(), 0)]

        requestNotificationPermission()

        let request = R2Client(config: cfg).signedGetObjectRequest(key: trimmedKey, timeoutInterval: 120)
        let task = session.downloadTask(with: request)
        task.taskDescription = trimmedKey
        activeTask = task
        task.resume()
    }

    func pause() {
        guard isDownloading, let task = activeTask else { return }
        userInitiatedPause = true
        statusText = "正在暂停…"
        task.cancel { [weak self] data in
            Task { @MainActor in
                guard let self else { return }
                self.resumeData = data
                self.activeTask = nil
                self.isDownloading = false
                self.isPaused = true
                self.speedBytesPerSec = 0
                self.etaSeconds = nil
                self.statusText = data != nil
                    ? "已暂停，点「继续下载」可断点续传"
                    : "已暂停（当前服务器不支持续传，继续将重新下载）"
            }
        }
    }

    func resume(config: R2Config) {
        guard let key = currentKey else { return }
        ensureBackgroundSession()
        guard let session = bgSession else { return }

        userInitiatedPause = false
        errorText = nil
        isPaused = false
        isDownloading = true
        speedSamples = [(Date(), downloadedBytes)]
        statusText = "正在恢复下载 \(currentFileName ?? key)…"

        if let data = resumeData {
            let task = session.downloadTask(withResumeData: data)
            task.taskDescription = key
            resumeData = nil
            activeTask = task
            task.resume()
        } else {
            startDownload(key: key, expectedSize: totalBytes > 0 ? totalBytes : nil, config: config)
        }
    }

    func cancel() {
        userInitiatedPause = false
        activeTask?.cancel()
        activeTask = nil
        resumeData = nil
        isDownloading = false
        isPaused = false
        currentKey = nil
        currentFileName = nil
        downloadedBytes = 0
        totalBytes = 0
        speedBytesPerSec = 0
        etaSeconds = nil
        statusText = "已取消下载"
    }

    // MARK: - Callbacks

    private func handleProgress(written: Int64, expected: Int64) {
        downloadedBytes = written
        if expected > 0 {
            totalBytes = expected
        }
        let now = Date()
        if let last = speedSamples.last, now.timeIntervalSince(last.0) < 0.5 {
            return
        }
        speedSamples.append((now, written))
        speedSamples.removeAll { now.timeIntervalSince($0.0) > 8 }
        if let first = speedSamples.first, speedSamples.count > 1 {
            let dt = now.timeIntervalSince(first.0)
            if dt > 1 {
                speedBytesPerSec = max(0, Double(written - first.1) / dt)
                etaSeconds = (speedBytesPerSec > 0 && totalBytes > 0)
                    ? Double(max(0, totalBytes - written)) / speedBytesPerSec
                    : nil
            }
        }
    }

    private func handleFileSaved(key: String, url: URL, size: Int64) {
        activeTask = nil
        resumeData = nil
        isDownloading = false
        isPaused = false
        downloadedBytes = size
        if totalBytes == 0 { totalBytes = size }
        speedBytesPerSec = 0
        etaSeconds = nil
        statusText = "下载完成：\(url.lastPathComponent)（\(UploadEngine.formatBytes(size))）"
        refreshLocalFiles()
        sendNotification(
            title: "R2下载完成",
            body: "\(url.lastPathComponent)（\(UploadEngine.formatBytes(size))）已保存到 App，可导出到「文件」"
        )
    }

    private func handleHttpError(key: String, status: Int, body: Data) {
        activeTask = nil
        resumeData = nil
        isDownloading = false
        isPaused = false
        speedBytesPerSec = 0
        etaSeconds = nil

        let err: R2Error
        if status > 0 {
            err = R2Client.errorFrom(status: status, body: body, context: "下载")
        } else {
            let msg = String(data: body, encoding: .utf8) ?? "保存本地文件失败"
            err = R2Error(message: "保存下载文件失败：\(msg)")
        }
        errorText = err.message
        statusText = "下载失败"
        sendNotification(title: "R2下载失败", body: "\(currentFileName ?? key)：\(err.message)")
    }

    private func handleComplete(key: String, error: Error?, resumeData: Data?) {
        if error == nil { return }
        if userInitiatedPause { return }

        activeTask = nil
        isDownloading = false
        speedBytesPerSec = 0
        etaSeconds = nil

        if let resumeData {
            self.resumeData = resumeData
            isPaused = true
        }
        let message = error?.localizedDescription ?? "未知错误"
        if (error as? URLError)?.code == .cancelled {
            statusText = resumeData != nil ? "下载已暂停，可点继续" : "下载已取消"
        } else {
            errorText = "下载失败：\(message)"
            statusText = resumeData != nil ? "下载中断，点「继续下载」续传" : "下载失败"
            sendNotification(title: "R2下载失败", body: "\(currentFileName ?? key)：\(message)")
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
            identifier: "r2dl-\(UUID().uuidString)",
            content: content,
            trigger: nil
        )
        UNUserNotificationCenter.current().add(request)
    }
}
