import UIKit
import UniformTypeIdentifiers

/// UIKit document picker presented imperatively from the top view controller.
///
/// SwiftUI's `.fileImporter` completion never delivered the selection on the
/// user's device (picker stayed open after tapping 打开）, so picking goes
/// through UIDocumentPickerViewController + delegate instead. `asCopy: true`
/// makes the system hand us sandbox copies, so no security-scoped access is
/// needed afterwards.
@MainActor
enum DocumentPickerPresenter {
    private static var activeCoordinator: Coordinator?

    static func present(onPick: @escaping ([URL]) -> Void,
                        onCancel: @escaping () -> Void) {
        guard let presenter = topViewController() else {
            onPick([])
            return
        }
        let picker = UIDocumentPickerViewController(forOpeningContentTypes: [.item],
                                                     asCopy: true)
        picker.allowsMultipleSelection = true
        picker.shouldShowFileExtensions = true
        let coordinator = Coordinator(onPick: onPick, onCancel: onCancel)
        picker.delegate = coordinator
        activeCoordinator = coordinator
        presenter.present(picker, animated: true)
    }

    private static func topViewController() -> UIViewController? {
        let scenes = UIApplication.shared.connectedScenes
            .compactMap { $0 as? UIWindowScene }
        let window = scenes.flatMap { $0.windows }.first { $0.isKeyWindow }
            ?? scenes.first?.windows.first
        var top = window?.rootViewController
        while let presented = top?.presentedViewController {
            top = presented
        }
        return top
    }

    final class Coordinator: NSObject, UIDocumentPickerDelegate {
        private let onPick: ([URL]) -> Void
        private let onCancel: () -> Void

        init(onPick: @escaping ([URL]) -> Void, onCancel: @escaping () -> Void) {
            self.onPick = onPick
            self.onCancel = onCancel
        }

        func documentPicker(_ controller: UIDocumentPickerViewController,
                            didPickDocumentsAt urls: [URL]) {
            // Enqueue first so the queue is already populated when the
            // picker finishes dismissing, then close it.
            let picked = urls
            DocumentPickerPresenter.activeCoordinator = nil
            // Deliver only after dismissal completes, so the remark prompt
            // can be presented reliably from the top view controller.
            controller.dismiss(animated: true) { [onPick] in
                onPick(picked)
            }
        }

        func documentPickerWasCancelled(_ controller: UIDocumentPickerViewController) {
            DocumentPickerPresenter.activeCoordinator = nil
            controller.dismiss(animated: true) { [onCancel] in
                onCancel()
            }
        }
    }
}

/// Imperative UIKit exporter using `UIDocumentPickerViewController(forExporting:asCopy:)`.
/// Lets the user save a downloaded file straight into the iOS Files app.
@MainActor
enum DocumentExporter {
    private static var activeCoordinator: Coordinator?

    static func export(
        url: URL,
        onComplete: @escaping () -> Void = {},
        onCancel: @escaping () -> Void = {}
    ) {
        guard let presenter = topViewController() else {
            onCancel()
            return
        }
        let picker = UIDocumentPickerViewController(forExporting: [url], asCopy: true)
        picker.shouldShowFileExtensions = true
        let coordinator = Coordinator(onComplete: onComplete, onCancel: onCancel)
        picker.delegate = coordinator
        activeCoordinator = coordinator
        presenter.present(picker, animated: true)
    }

    private static func topViewController() -> UIViewController? {
        let scenes = UIApplication.shared.connectedScenes
            .compactMap { $0 as? UIWindowScene }
        let window = scenes.flatMap { $0.windows }.first { $0.isKeyWindow }
            ?? scenes.first?.windows.first
        var top = window?.rootViewController
        while let presented = top?.presentedViewController {
            top = presented
        }
        return top
    }

    final class Coordinator: NSObject, UIDocumentPickerDelegate {
        private let onComplete: () -> Void
        private let onCancel: () -> Void

        init(onComplete: @escaping () -> Void, onCancel: @escaping () -> Void) {
            self.onComplete = onComplete
            self.onCancel = onCancel
        }

        func documentPicker(_ controller: UIDocumentPickerViewController,
                            didPickDocumentsAt urls: [URL]) {
            DocumentExporter.activeCoordinator = nil
            controller.dismiss(animated: true) { [onComplete] in
                onComplete()
            }
        }

        func documentPickerWasCancelled(_ controller: UIDocumentPickerViewController) {
            DocumentExporter.activeCoordinator = nil
            controller.dismiss(animated: true) { [onCancel] in
                onCancel()
            }
        }
    }
}

/// Presents the system share sheet for a downloaded local file.
@MainActor
enum SharePresenter {
    static func present(url: URL) {
        let scenes = UIApplication.shared.connectedScenes
            .compactMap { $0 as? UIWindowScene }
        let window = scenes.flatMap { $0.windows }.first { $0.isKeyWindow }
            ?? scenes.first?.windows.first
        var top = window?.rootViewController
        while let presented = top?.presentedViewController {
            top = presented
        }
        guard let presenter = top else { return }
        let activity = UIActivityViewController(activityItems: [url], applicationActivities: nil)
        if let popover = activity.popoverPresentationController {
            popover.sourceView = presenter.view
            popover.sourceRect = CGRect(
                x: presenter.view.bounds.midX,
                y: presenter.view.bounds.midY,
                width: 0,
                height: 0
            )
            popover.permittedArrowDirections = []
        }
        presenter.present(activity, animated: true)
    }
}

