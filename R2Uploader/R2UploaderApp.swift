import SwiftUI
import UIKit

/// Receives background-URLSession relaunch events. Touching
/// UploadEngine.shared early guarantees the background session (same
/// identifier) and its delegate exist before the system delivers the
/// queued task completions, even when the app was relaunched in the
/// background with no UI yet.
final class AppDelegate: NSObject, UIApplicationDelegate {
    func application(_ application: UIApplication,
                     didFinishLaunchingWithOptions launchOptions: [UIApplication.LaunchOptionsKey: Any]? = nil) -> Bool {
        UploadEngine.shared.ensureBackgroundSession()
        DownloadEngine.shared.ensureBackgroundSession()
        return true
    }

    func application(_ application: UIApplication,
                     handleEventsForBackgroundURLSession identifier: String,
                     completionHandler: @escaping () -> Void) {
        if identifier == DownloadEngine.backgroundSessionID {
            DownloadEngine.shared.noteBackgroundWake(identifier: identifier,
                                                     completionHandler: completionHandler)
        } else {
            UploadEngine.shared.noteBackgroundWake(identifier: identifier,
                                                   completionHandler: completionHandler)
        }
    }
}

@main
struct R2UploaderApp: App {
    @UIApplicationDelegateAdaptor(AppDelegate.self) private var appDelegate

    var body: some Scene {
        WindowGroup {
            ContentView()
        }
    }
}
