import SwiftUI
import UIKit
import UniformTypeIdentifiers

/// SwiftUI sheet-driven document picker, single file, `asCopy: false`.
///
/// A 20GB file must NOT be copied into the sandbox first (that doubles the
/// space needed and can fail outright), so we take the security-scoped URL
/// and read it in place, part by part.
///
/// Presentation is state-driven (`.sheet` + `UIViewControllerRepresentable`)
/// instead of imperative `topViewController.present(...)`: on the user's
/// device the imperative version opened the picker but tapping a file did
/// nothing and the picker never closed (delegate callback not delivered).
/// The coordinator is held by the representable context, selection is
/// delivered to `onPick` first, and only then is the sheet closed through
/// the binding — the same deliver-then-dismiss order that worked on device
/// in AppFiles.
struct DocumentPicker: UIViewControllerRepresentable {
    @Binding var isPresented: Bool
    var onPick: (URL) -> Void

    func makeCoordinator() -> Coordinator {
        Coordinator(parent: self)
    }

    func makeUIViewController(context: Context) -> UIDocumentPickerViewController {
        // Broadest possible set so any extension (ipa/zip/video/unknown)
        // stays tappable: `.data` covers files, `.item`/`.content` cover
        // everything else providers may vend.
        let picker = UIDocumentPickerViewController(
            forOpeningContentTypes: [.data, .item, .content],
            asCopy: false)
        picker.allowsMultipleSelection = false
        picker.shouldShowFileExtensions = true
        picker.delegate = context.coordinator
        return picker
    }

    func updateUIViewController(_ uiViewController: UIDocumentPickerViewController,
                                context: Context) {
        // Keep the coordinator's parent (binding + callback) current.
        context.coordinator.parent = self
    }

    final class Coordinator: NSObject, UIDocumentPickerDelegate {
        var parent: DocumentPicker

        init(parent: DocumentPicker) {
            self.parent = parent
        }

        func documentPicker(_ controller: UIDocumentPickerViewController,
                            didPickDocumentsAt urls: [URL]) {
            // Deliver the selection first, then close via the binding.
            // No dismiss-completion callback: that path silently dropped
            // the selection on device.
            if let url = urls.first {
                parent.onPick(url)
            }
            parent.isPresented = false
        }

        func documentPickerWasCancelled(_ controller: UIDocumentPickerViewController) {
            parent.isPresented = false
        }
    }
}
