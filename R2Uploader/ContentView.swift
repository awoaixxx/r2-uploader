import SwiftUI
import UIKit

@MainActor
final class ConfigStore: ObservableObject {
    @Published var config: R2Config = R2Config.load()
    func save(_ newConfig: R2Config) {
        config = newConfig.trimmed
        config.save()
    }
}

struct ContentView: View {
    @StateObject private var store = ConfigStore()
    // Shared singleton: the AppDelegate / background-session wake path must
    // drive the same engine instance the UI observes.
    @StateObject private var engine = UploadEngine.shared
    @StateObject private var downloader = DownloadEngine.shared
    @Environment(\.scenePhase) private var scenePhase
    @State private var showingSettings = false
    @State private var showingBrowser = false
    @State private var confirmingCancel = false
    @State private var copied = false

    var body: some View {
        NavigationStack {
            List {
                configSection
                if engine.job != nil { jobSection }
                fileSection
                if (engine.isUploading || engine.sentBytes > 0), engine.completedInfo == nil { progressSection }
                actionSection
                if let completed = engine.completedInfo { completedSection(completed) }
                if let error = engine.errorText {
                    Section {
                        Text(error)
                            .foregroundStyle(.red)
                            .font(.callout)
                            .textSelection(.enabled)
                    }
                }
                downloadSection
                Section {
                    Text("支持后台上传与下载：开始后锁屏或切到后台都会继续传输，完成或失败会发通知。手动从后台划掉 App 会停止传输，进度已保存，回来可继续。")
                        .font(.footnote)
                        .foregroundStyle(.secondary)
                }
            }
            .navigationTitle("R2上传")
            .toolbar {
                ToolbarItem(placement: .topBarTrailing) {
                    Button {
                        showingSettings = true
                    } label: {
                        Label("设置", systemImage: "gearshape")
                    }
                }
            }
            .sheet(isPresented: $showingSettings) {
                SettingsView(store: store)
            }
            .sheet(isPresented: $showingBrowser) {
                BucketBrowserView(config: store.config, downloader: downloader)
            }
            .onChange(of: scenePhase) { _, phase in
                if phase == .active {
                    engine.appBecameActive()
                }
            }
            .confirmationDialog(engine.overwritePrompt ?? "",
                                isPresented: Binding(
                                    get: { engine.overwritePrompt != nil },
                                    set: { if !$0 { engine.dismissOverwrite() } }),
                                titleVisibility: .visible) {
                Button("覆盖", role: .destructive) { engine.confirmOverwrite() }
                Button("加时间戳改名上传") { engine.confirmRename() }
                Button("取消", role: .cancel) { engine.dismissOverwrite() }
            }
            .confirmationDialog("取消上传会中止服务器上的分片会话，已传分片作废。确定吗？",
                                isPresented: $confirmingCancel,
                                titleVisibility: .visible) {
                Button("确定取消", role: .destructive) {
                    engine.cancelJob(config: store.config)
                }
                Button("不取消", role: .cancel) {}
            }
        }
    }

    /// Same imperative picker as AppFiles (device-verified): asCopy copies
    /// land in our sandbox, multi-select on, delivery in the dismiss
    /// completion. Only the first file is uploaded.
    private func presentPicker() {
        DocumentPickerPresenter.present(onPick: { urls in
            engine.selectFiles(urls)
        }, onCancel: {})
    }

    private var configSection: some View {
        Section("目标桶（只传这一个）") {
            if store.config.isComplete {
                LabeledContent("桶", value: store.config.bucket)
                if !store.config.prefix.isEmpty {
                    LabeledContent("目录", value: store.config.prefix)
                }
            } else {
                Text("还没配置。先去设置填 Account ID、桶名和 R2 API 令牌的 Access Key / Secret。")
                    .foregroundStyle(.secondary)
                Button("去设置") { showingSettings = true }
            }
        }
    }

    private var jobSection: some View {
        Section("未完成任务") {
            if let job = engine.job {
                LabeledContent("文件", value: job.fileName)
                LabeledContent("Key", value: job.key)
                LabeledContent("大小", value: UploadEngine.formatBytes(job.fileSize))
                LabeledContent("分片", value: "\(job.completed.count)/\(job.totalParts) 片已传")
                if engine.needsReselect {
                    Text("App 内的文件副本无法自动打开，请重新选择同一个文件续传（会重新复制进 App）。")
                        .font(.callout)
                        .foregroundStyle(.orange)
                }
            }
        }
    }

    private var fileSection: some View {
        Section("文件") {
            if let name = engine.selectedName {
                LabeledContent("已选", value: name)
                LabeledContent("大小", value: UploadEngine.formatBytes(engine.selectedSize))
            } else {
                Text("未选择文件，支持单个文件 20GB 以上分片直传。")
                    .foregroundStyle(.secondary)
            }
            Button(engine.job == nil ? "选择文件" : "重新选择同一文件") {
                presentPicker()
            }
            .disabled(engine.isUploading)
            Text("选择后系统会先把文件复制进 App，大文件需要足够剩余空间，复制可能需要一些时间（复制完成选择器才会关闭）。上传完成或取消后自动删除副本释放空间；多选只传第一个。")
                .font(.footnote)
                .foregroundStyle(.secondary)
        }
    }

    private var progressSection: some View {
        Section("进度") {
            ProgressView(value: engine.progress)
            LabeledContent("已传",
                           value: "\(UploadEngine.formatBytes(engine.sentBytes)) / \(UploadEngine.formatBytes(engine.totalBytes))（\(Int(engine.progress * 100))%）")
            if engine.totalParts > 0 {
                LabeledContent("分片", value: "\(engine.doneParts)/\(engine.totalParts) 片")
            }
            if engine.isUploading {
                LabeledContent("速度",
                               value: engine.speedBytesPerSec > 0
                                   ? "\(UploadEngine.formatBytes(Int64(engine.speedBytesPerSec)))/秒" : "计算中…")
                if let eta = engine.etaSeconds {
                    LabeledContent("预计剩余", value: UploadEngine.formatDuration(eta))
                }
            }
            if !engine.statusText.isEmpty {
                Text(engine.statusText).font(.callout).foregroundStyle(.secondary)
            }
        }
    }

    private var actionSection: some View {
        Section {
            if engine.isUploading {
                Button("暂停") { engine.pause() }
                Button("取消上传", role: .destructive) { confirmingCancel = true }
            } else if engine.job != nil {
                Button(engine.needsReselect ? "重新选择文件后继续" : "继续上传") {
                    if engine.needsReselect {
                        presentPicker()
                    } else {
                        engine.start(config: store.config)
                    }
                }
                Button("取消未完成任务", role: .destructive) { confirmingCancel = true }
            } else {
                Button("开始上传") { engine.start(config: store.config) }
                    .disabled(engine.selectedName == nil || !store.config.isComplete)
            }
            if !engine.isUploading, engine.job == nil, !engine.statusText.isEmpty,
               engine.completedInfo == nil {
                Text(engine.statusText).font(.callout).foregroundStyle(.secondary)
            }
        }
    }

    private func completedSection(_ info: String) -> some View {
        Section("完成") {
            Text(info).font(.callout)
            if let key = engine.completedKey {
                Button(copied ? "已复制 Key" : "复制 Key") {
                    UIPasteboard.general.string = key
                    copied = true
                }
                Button("下载此文件") {
                    downloader.startDownload(key: key, config: store.config)
                }
                .disabled(!store.config.isComplete || downloader.isDownloading)
            }
        }
    }

    private var downloadSection: some View {
        Section("下载（桶内文件）") {
            Button {
                showingBrowser = true
            } label: {
                Label("浏览桶内文件并下载", systemImage: "arrow.down.circle")
            }
            .disabled(!store.config.isComplete)

            if downloader.isDownloading || downloader.isPaused {
                VStack(alignment: .leading, spacing: 6) {
                    Text(downloader.currentFileName ?? downloader.currentKey ?? "")
                        .font(.callout.weight(.medium))
                        .lineLimit(1)
                    ProgressView(value: downloader.progress)
                    if downloader.totalBytes > 0 {
                        LabeledContent(
                            "已下载",
                            value: "\(UploadEngine.formatBytes(downloader.downloadedBytes)) / \(UploadEngine.formatBytes(downloader.totalBytes))（\(Int(downloader.progress * 100))%）"
                        )
                    } else {
                        LabeledContent(
                            "已下载",
                            value: UploadEngine.formatBytes(downloader.downloadedBytes)
                        )
                    }
                    if downloader.isDownloading {
                        LabeledContent(
                            "速度",
                            value: downloader.speedBytesPerSec > 0
                                ? "\(UploadEngine.formatBytes(Int64(downloader.speedBytesPerSec)))/秒"
                                : "计算中…"
                        )
                        if let eta = downloader.etaSeconds {
                            LabeledContent("预计剩余", value: UploadEngine.formatDuration(eta))
                        }
                    }
                    if !downloader.statusText.isEmpty {
                        Text(downloader.statusText)
                            .font(.footnote)
                            .foregroundStyle(.secondary)
                    }
                }
                if downloader.isDownloading {
                    Button("暂停下载") { downloader.pause() }
                } else if downloader.isPaused {
                    Button("继续下载") { downloader.resume(config: store.config) }
                }
                Button("取消下载", role: .destructive) { downloader.cancel() }
            } else if !downloader.statusText.isEmpty {
                Text(downloader.statusText)
                    .font(.footnote)
                    .foregroundStyle(.secondary)
            }

            if let dlError = downloader.errorText {
                Text(dlError)
                    .font(.callout)
                    .foregroundStyle(.red)
                    .textSelection(.enabled)
            }

            if !downloader.localFiles.isEmpty {
                ForEach(downloader.localFiles) { file in
                    VStack(alignment: .leading, spacing: 6) {
                        HStack {
                            Text(file.fileName)
                                .font(.callout)
                                .lineLimit(1)
                            Spacer()
                            Text(UploadEngine.formatBytes(file.size))
                                .font(.footnote)
                                .foregroundStyle(.secondary)
                        }
                        HStack(spacing: 16) {
                            Button("保存到「文件」") {
                                DocumentExporter.export(url: file.url)
                            }
                            .font(.footnote)
                            .buttonStyle(.borderless)

                            Button("分享") {
                                SharePresenter.present(url: file.url)
                            }
                            .font(.footnote)
                            .buttonStyle(.borderless)

                            Spacer()

                            Button("删除", role: .destructive) {
                                downloader.deleteLocalFile(file)
                            }
                            .font(.footnote)
                            .buttonStyle(.borderless)
                        }
                    }
                    .padding(.vertical, 2)
                }
            }
        }
    }
}

struct BucketBrowserView: View {
    let config: R2Config
    @ObservedObject var downloader: DownloadEngine
    @Environment(\.dismiss) private var dismiss

    @State private var objects: [R2Object] = []
    @State private var loading = false
    @State private var errorText: String?
    @State private var searchText = ""
    @State private var manualKey = ""
    @State private var includeAllPrefixes = false

    private var filteredObjects: [R2Object] {
        let q = searchText.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !q.isEmpty else { return objects }
        return objects.filter { $0.key.localizedCaseInsensitiveContains(q) }
    }

    var body: some View {
        NavigationStack {
            List {
                Section("按 Key 直接下载") {
                    HStack {
                        TextField("输入对象 Key（如 backup/a.zip）", text: $manualKey)
                            .textInputAutocapitalization(.never)
                            .autocorrectionDisabled()
                        Button("下载") {
                            let key = manualKey.trimmingCharacters(in: .whitespacesAndNewlines)
                            guard !key.isEmpty else { return }
                            downloader.startDownload(key: key, config: config)
                            dismiss()
                        }
                        .disabled(manualKey.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty)
                    }
                }

                if !config.prefix.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
                    Section {
                        Toggle("显示整个桶（忽略目录 \(config.prefix)）", isOn: $includeAllPrefixes)
                            .onChange(of: includeAllPrefixes) { _, _ in
                                loadObjects()
                            }
                    }
                }

                Section("桶内文件（\(filteredObjects.count)）") {
                    if loading {
                        HStack {
                            ProgressView()
                            Text("正在读取文件列表…")
                                .foregroundStyle(.secondary)
                        }
                    } else if let errorText {
                        Text(errorText)
                            .foregroundStyle(.red)
                            .font(.callout)
                            .textSelection(.enabled)
                    } else if filteredObjects.isEmpty {
                        Text(objects.isEmpty ? "没有找到文件" : "没有匹配搜索结果的文件")
                            .foregroundStyle(.secondary)
                    } else {
                        ForEach(filteredObjects) { obj in
                            Button {
                                downloader.startDownload(
                                    key: obj.key,
                                    expectedSize: obj.size,
                                    config: config
                                )
                                dismiss()
                            } label: {
                                VStack(alignment: .leading, spacing: 4) {
                                    Text(obj.fileName)
                                        .font(.callout.weight(.medium))
                                        .foregroundStyle(.primary)
                                        .lineLimit(1)
                                    HStack {
                                        Text(obj.key)
                                            .font(.caption)
                                            .foregroundStyle(.secondary)
                                            .lineLimit(1)
                                        Spacer()
                                        Text(UploadEngine.formatBytes(obj.size))
                                            .font(.caption)
                                            .foregroundStyle(.secondary)
                                    }
                                }
                                .padding(.vertical, 2)
                            }
                        }
                    }
                }
            }
            .navigationTitle("桶内文件")
            .searchable(text: $searchText, prompt: "搜索文件名或 Key")
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("关闭") { dismiss() }
                }
                ToolbarItem(placement: .topBarTrailing) {
                    Button {
                        loadObjects()
                    } label: {
                        Image(systemName: "arrow.clockwise")
                    }
                    .disabled(loading)
                }
            }
            .onAppear {
                if objects.isEmpty {
                    loadObjects()
                }
            }
        }
    }

    private func loadObjects() {
        loading = true
        errorText = nil
        let cfg = config.trimmed
        let prefix = includeAllPrefixes ? nil : cfg.prefix
        Task {
            defer { loading = false }
            do {
                objects = try await R2Client(config: cfg).listObjectsV2(prefix: prefix)
            } catch {
                errorText = (error as? R2Error)?.message ?? error.localizedDescription
            }
        }
    }
}

struct SettingsView: View {
    @ObservedObject var store: ConfigStore
    @Environment(\.dismiss) private var dismiss
    @State private var draft: R2Config
    @State private var testing = false
    @State private var testResult: String?
    @State private var testOK = false

    init(store: ConfigStore) {
        _store = ObservedObject(wrappedValue: store)
        _draft = State(initialValue: store.config)
    }

    var body: some View {
        NavigationStack {
            Form {
                Section("单个桶配置") {
                    TextField("Account ID", text: $draft.accountID)
                        .textInputAutocapitalization(.never)
                        .autocorrectionDisabled()
                    TextField("桶名（Bucket）", text: $draft.bucket)
                        .textInputAutocapitalization(.never)
                        .autocorrectionDisabled()
                    TextField("Access Key ID", text: $draft.accessKeyID)
                        .textInputAutocapitalization(.never)
                        .autocorrectionDisabled()
                    SecureField("Secret Access Key", text: $draft.secretAccessKey)
                        .textInputAutocapitalization(.never)
                        .autocorrectionDisabled()
                    TextField("上传目录 prefix（可选，如 backup）", text: $draft.prefix)
                        .textInputAutocapitalization(.never)
                        .autocorrectionDisabled()
                }
                Section {
                    Button(testing ? "测试中…" : "测试连接") {
                        testConnection()
                    }
                    .disabled(testing || !draft.isComplete)
                    if let testResult {
                        Text(testResult)
                            .font(.callout)
                            .foregroundStyle(testOK ? .green : .red)
                    }
                }
                Section("怎么拿密钥") {
                    Text("Cloudflare 面板 → R2 → 管理 R2 API 令牌 → 创建 API 令牌：权限选 Object Read & Write，指定只限这一个桶。创建后页面给的 Access Key ID 和 Secret Access Key 填到上面，Account ID 在 R2 概览页。密钥只存在本机钥匙串，不会上传到任何服务器。")
                        .font(.footnote)
                        .foregroundStyle(.secondary)
                }
            }
            .navigationTitle("设置")
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("取消") { dismiss() }
                }
                ToolbarItem(placement: .confirmationAction) {
                    Button("保存") {
                        store.save(draft)
                        dismiss()
                    }
                }
            }
        }
    }

    private func testConnection() {
        testing = true
        testResult = nil
        let config = draft.trimmed
        store.save(draft) // testing also saves, so a passed test is kept
        Task {
            defer { testing = false }
            let client = R2Client(config: config)
            do {
                let status = try await client.headBucketStatus()
                if status == 200 {
                    testOK = true
                    testResult = "连接成功：桶 \(config.bucket) 可访问"
                    return
                }
                if status == 404 {
                    testOK = false
                    testResult = "连接失败：HTTP 404，桶不存在或 Account ID 不对"
                    return
                }
                guard status == 403 else {
                    testOK = false
                    testResult = "连接失败：HTTP \(status)，检查 Account ID、桶名和密钥"
                    return
                }
                // A bucket-scoped Object Read & Write token may be refused
                // the bucket-level HeadBucket call while object uploads work
                // fine; a 404 on a probe object proves object access.
                let probe = try await client.headObject(key: ".r2-uploader-connection-test")
                if probe == nil {
                    testOK = true
                    testResult = "连接成功：密钥可访问桶 \(config.bucket)（HeadBucket 返回 HTTP \(status)，属桶级权限限制，上传不受影响）"
                } else {
                    testOK = true
                    testResult = "连接成功：桶 \(config.bucket) 可访问"
                }
            } catch {
                testOK = false
                testResult = (error as? R2Error)?.message
                    ?? "连接失败：\(error.localizedDescription)"
            }
        }
    }
}
