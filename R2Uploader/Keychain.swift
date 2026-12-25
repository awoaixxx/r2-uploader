import Foundation
import Security

enum Keychain {
    private static let service = "com.sry.r2uploader"

    static func set(_ value: String, for key: String) {
        let query: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: key,
        ]
        SecItemDelete(query as CFDictionary)
        if value.isEmpty { return }
        var add = query
        add[kSecValueData as String] = Data(value.utf8)
        add[kSecAttrAccessible as String] = kSecAttrAccessibleAfterFirstUnlock
        SecItemAdd(add as CFDictionary, nil)
    }

    static func get(_ key: String) -> String {
        let query: [String: Any] = [
            kSecClass as String: kSecClassGenericPassword,
            kSecAttrService as String: service,
            kSecAttrAccount as String: key,
            kSecReturnData as String: true,
            kSecMatchLimit as String: kSecMatchLimitOne,
        ]
        var item: CFTypeRef?
        guard SecItemCopyMatching(query as CFDictionary, &item) == errSecSuccess,
              let data = item as? Data,
              let value = String(data: data, encoding: .utf8) else { return "" }
        return value
    }
}

/// The one and only bucket configuration. There is deliberately no bucket
/// list / switching anywhere in the app: a single set of credentials scoped
/// (by the token the user creates in Cloudflare) to a single bucket.
struct R2Config: Equatable {
    var accountID: String = ""
    var bucket: String = ""
    var accessKeyID: String = ""
    var secretAccessKey: String = ""
    var prefix: String = ""

    var isComplete: Bool {
        !accountID.trimmingCharacters(in: .whitespaces).isEmpty
            && !bucket.trimmingCharacters(in: .whitespaces).isEmpty
            && !accessKeyID.trimmingCharacters(in: .whitespaces).isEmpty
            && !secretAccessKey.isEmpty
    }

    var trimmed: R2Config {
        R2Config(accountID: accountID.trimmingCharacters(in: .whitespacesAndNewlines),
                 bucket: bucket.trimmingCharacters(in: .whitespacesAndNewlines),
                 accessKeyID: accessKeyID.trimmingCharacters(in: .whitespacesAndNewlines),
                 secretAccessKey: secretAccessKey.trimmingCharacters(in: .whitespacesAndNewlines),
                 prefix: prefix.trimmingCharacters(in: .whitespacesAndNewlines))
    }

    /// Object key for a file name, applying the optional prefix folder.
    func key(forFileName name: String) -> String {
        let p = trimmed.prefix.trimmingCharacters(in: CharacterSet(charactersIn: "/ "))
        return p.isEmpty ? name : "\(p)/\(name)"
    }

    static func load() -> R2Config {
        R2Config(accountID: Keychain.get("accountID"),
                 bucket: Keychain.get("bucket"),
                 accessKeyID: Keychain.get("accessKeyID"),
                 secretAccessKey: Keychain.get("secretAccessKey"),
                 prefix: Keychain.get("prefix"))
    }

    func save() {
        let c = trimmed
        Keychain.set(c.accountID, for: "accountID")
        Keychain.set(c.bucket, for: "bucket")
        Keychain.set(c.accessKeyID, for: "accessKeyID")
        Keychain.set(c.secretAccessKey, for: "secretAccessKey")
        Keychain.set(c.prefix, for: "prefix")
    }
}
