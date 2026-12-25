import UIKit
import UniformTypeIdentifiers

/// UIKit document picker, single file, `asCopy: false`.
/// A 20GB file must NOT be copied into the sandbox first (that doubles the
/// space needed and can fail outright), so we take the security-scoped URL
/// and read it in place, part by part.
@MainActor
enum DocumentPickerPresenter {
    private static var activeCoordinator: Coordinator?

    static func present(onPick: @escaping (URL) -> Void) {
        guard let presenter = topViewController() else { return }
        let picker = UIDocumentPickerViewController(forOpeningContentTypes: [.item],
                                                     asCopy: false)
        picker.allowsMultipleSelection = false
        picker.shouldShowFileExtensions = true
        let coordinator = Coordinator(onPick: onPick)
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
        private let onPick: (URL) -> Void

        init(onPick: @escaping (URL) -> Void) {
            self.onPick = onPick
        }

        func documentPicker(_ controller: UIDocumentPickerViewController,
                            didPickDocumentsAt urls: [URL]) {
            let picked = urls.first
            DocumentPickerPresenter.activeCoordinator = nil
            controller.dismiss(animated: true) { [onPick] in
                if let picked { onPick(picked) }
            }
        }

        func documentPickerWasCancelled(_ controller: UIDocumentPickerViewController) {
            DocumentPickerPresenter.activeCoordinator = nil
            controller.dismiss(animated: true)
        }
    }
}
