import Foundation
import CryptoKit

struct R2Error: Error, CustomStringConvertible {
    var message: String
    var status: Int?
    var code: String?
    var description: String { message }

    /// Whether the failure is typically transient and worth retrying.
    var isRetryable: Bool {
        if let code, Self.retryableCodes.contains(code) {
            return true
        }
        guard let status else {
            return true // Network-level failure without HTTP response
        }
        return status == 408 || status == 429 || status >= 500
    }

    static let retryableCodes: Set<String> = [
        "RequestTimeTooSkewed",
        "SignatureDoesNotMatch",
        "RequestExpired",
        "ExpiredToken",
        "RequestTimeout",
        "SlowDown",
        "InternalError",
        "ServiceUnavailable",
    ]
}

/// Direct S3-compatible client for a single Cloudflare R2 bucket.
/// Path-style: https://<account>.r2.cloudflarestorage.com/<bucket>/<key>
/// Region "auto", service "s3", AWS Signature Version 4 (CryptoKit).
struct R2Client {
    let config: R2Config

    static let unsignedPayload = "UNSIGNED-PAYLOAD"

    private static let controlSession: URLSession = {
        let cfg = URLSessionConfiguration.default
        cfg.waitsForConnectivity = true
        cfg.timeoutIntervalForRequest = 60
        cfg.timeoutIntervalForResource = 300
        cfg.httpMaximumConnectionsPerHost = 4
        return URLSession(configuration: cfg)
    }()

    private var host: String {
        "\(config.accountID).r2.cloudflarestorage.com"
    }

    // MARK: - SigV4 helpers

    static func percentEncode(_ s: String) -> String {
        // RFC 3986 unreserved characters only: A-Z a-z 0-9 - . _ ~
        var out = ""
        out.reserveCapacity(s.utf8.count)
        for byte in s.utf8 {
            if (byte >= 0x41 && byte <= 0x5A) // A-Z
                || (byte >= 0x61 && byte <= 0x7A) // a-z
                || (byte >= 0x30 && byte <= 0x39) // 0-9
                || byte == 0x2D || byte == 0x2E || byte == 0x5F || byte == 0x7E {
                out.append(Character(UnicodeScalar(byte)))
            } else {
                out += String(format: "%%%02X", byte)
            }
        }
        return out
    }

    static func canonicalURI(bucket: String, key: String?) -> String {
        var path = "/" + percentEncode(bucket)
        if let key, !key.isEmpty {
            let trimmedKey = key.hasPrefix("/") ? String(key.drop(while: { $0 == "/" })) : key
            if !trimmedKey.isEmpty {
                for segment in trimmedKey.split(separator: "/", omittingEmptySubsequences: false) {
                    path += "/" + percentEncode(String(segment))
                }
            }
        }
        return path
    }

    static func canonicalQuery(_ query: [(String, String?)]) -> String {
        var pairs: [(String, String)] = []
        pairs.reserveCapacity(query.count)
        for item in query {
            pairs.append((percentEncode(item.0), percentEncode(item.1 ?? "")))
        }
        pairs.sort { a, b in
            a.0 != b.0 ? a.0 < b.0 : a.1 < b.1
        }
        return pairs.map { "\($0.0)=\($0.1)" }.joined(separator: "&")
    }

    static func sha256Hex(_ data: Data) -> String {
        SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined()
    }

    private static func hmac(_ key: Data, _ message: String) -> Data {
        Data(HMAC<SHA256>.authenticationCode(
            for: Data(message.utf8),
            using: SymmetricKey(data: key)
        ))
    }

    private static let amzDateFormatter: DateFormatter = {
        let f = DateFormatter()
        f.locale = Locale(identifier: "en_US_POSIX")
        f.timeZone = TimeZone(secondsFromGMT: 0)
        f.dateFormat = "yyyyMMdd'T'HHmmss'Z'"
        return f
    }()

    private static let dateLock = NSLock()

    private static func formattedAmzDate(_ date: Date = Date()) -> String {
        dateLock.lock()
        defer { dateLock.unlock() }
        return amzDateFormatter.string(from: date)
    }

    /// Build a SigV4-signed URLRequest.
    /// Does NOT manually set reserved headers (`Host` or `Content-Length`) —
    /// `URLSession` emits both automatically from the URL and body/file size.
    func signedRequest(
        method: String,
        key: String?,
        query: [(String, String?)] = [],
        body: Data? = nil,
        contentType: String? = nil,
        payloadHash: String? = nil,
        timeoutInterval: TimeInterval = 60
    ) -> URLRequest {
        let resolvedHash = payloadHash ?? Self.sha256Hex(body ?? Data())
        let amzDate = Self.formattedAmzDate()
        let dateStamp = String(amzDate.prefix(8))

        let uri = Self.canonicalURI(bucket: config.bucket, key: key)
        let queryString = Self.canonicalQuery(query)

        let canonicalHeaders = "host:\(host)\nx-amz-content-sha256:\(resolvedHash)\nx-amz-date:\(amzDate)\n"
        let signedHeaders = "host;x-amz-content-sha256;x-amz-date"
        let canonicalRequest = [
            method,
            uri,
            queryString,
            canonicalHeaders,
            signedHeaders,
            resolvedHash,
        ].joined(separator: "\n")

        let scope = "\(dateStamp)/auto/s3/aws4_request"
        let stringToSign = [
            "AWS4-HMAC-SHA256",
            amzDate,
            scope,
            Self.sha256Hex(Data(canonicalRequest.utf8)),
        ].joined(separator: "\n")

        var signingKey = Self.hmac(Data("AWS4\(config.secretAccessKey)".utf8), dateStamp)
        signingKey = Self.hmac(signingKey, "auto")
        signingKey = Self.hmac(signingKey, "s3")
        signingKey = Self.hmac(signingKey, "aws4_request")
        let signature = Self.hmac(signingKey, stringToSign)
            .map { String(format: "%02x", $0) }.joined()

        var components = URLComponents()
        components.scheme = "https"
        components.host = host
        components.percentEncodedPath = uri
        if !queryString.isEmpty {
            components.percentEncodedQuery = queryString
        }

        // Fallback URL ensures malformed Account ID surfaces as a network error instead of crashing.
        var request = URLRequest(url: components.url ?? URL(string: "https://invalid.invalid")!)
        request.httpMethod = method
        request.timeoutInterval = timeoutInterval
        request.setValue(resolvedHash, forHTTPHeaderField: "x-amz-content-sha256")
        request.setValue(amzDate, forHTTPHeaderField: "x-amz-date")
        request.setValue(
            "AWS4-HMAC-SHA256 Credential=\(config.accessKeyID)/\(scope), "
                + "SignedHeaders=\(signedHeaders), Signature=\(signature)",
            forHTTPHeaderField: "Authorization"
        )
        if let contentType {
            request.setValue(contentType, forHTTPHeaderField: "Content-Type")
        }
        if let body {
            request.httpBody = body
        }
        return request
    }

    /// Signed UploadPart request for a background `URLSession.uploadTask(with:fromFile:)`.
    /// Uses `UNSIGNED-PAYLOAD` over HTTPS so we don't spend background CPU time
    /// re-hashing tens of megabytes before enqueueing; integrity is protected by
    /// TLS and verified via the server-returned ETag on every part.
    func signedUploadPartRequest(key: String, uploadID: String, number: Int) -> URLRequest {
        signedRequest(
            method: "PUT",
            key: key,
            query: [("partNumber", String(number)), ("uploadId", uploadID)],
            body: nil,
            contentType: "application/octet-stream",
            payloadHash: Self.unsignedPayload,
            timeoutInterval: 120
        )
    }

    // MARK: - XML helpers

    static func xmlUnescape(_ s: String) -> String {
        s.replacingOccurrences(of: "&quot;", with: "\"")
            .replacingOccurrences(of: "&apos;", with: "'")
            .replacingOccurrences(of: "&lt;", with: "<")
            .replacingOccurrences(of: "&gt;", with: ">")
            .replacingOccurrences(of: "&amp;", with: "&")
    }

    static func xmlEscape(_ s: String) -> String {
        s.replacingOccurrences(of: "&", with: "&amp;")
            .replacingOccurrences(of: "<", with: "&lt;")
            .replacingOccurrences(of: ">", with: "&gt;")
            .replacingOccurrences(of: "\"", with: "&quot;")
            .replacingOccurrences(of: "'", with: "&apos;")
    }

    static func xmlValue(_ tag: String, in xml: String) -> String? {
        guard let start = xml.range(of: "<\(tag)>"),
              let end = xml.range(of: "</\(tag)>", range: start.upperBound..<xml.endIndex)
        else { return nil }
        return xmlUnescape(String(xml[start.upperBound..<end.lowerBound]))
    }

    static func errorFrom(status: Int, body: Data, context: String) -> R2Error {
        let xml = String(data: body, encoding: .utf8) ?? ""
        let code = xmlValue("Code", in: xml)
        let message = xmlValue("Message", in: xml)
        var text = "\(context)失败：HTTP \(status)"
        if let code, !code.isEmpty { text += "，\(code)" }
        if let message, !message.isEmpty { text += "，\(message)" }
        if status == 403 {
            text += "（请检查 Account ID、Access Key / Secret 是否正确，令牌权限是否为 Object Read & Write 且包含该桶）"
        }
        return R2Error(message: text, status: status, code: code)
    }

    // MARK: - Control-plane transport

    func perform(
        method: String,
        key: String?,
        query: [(String, String?)] = [],
        body: Data? = nil,
        contentType: String? = nil,
        context: String,
        okStatuses: Set<Int> = [200, 204],
        maxAttempts: Int = 4
    ) async throws -> (Data, HTTPURLResponse) {
        var lastError: R2Error?
        for attempt in 1...max(1, maxAttempts) {
            if Task.isCancelled { throw R2Error(message: "已取消") }
            do {
                let request = signedRequest(
                    method: method,
                    key: key,
                    query: query,
                    body: body,
                    contentType: contentType,
                    timeoutInterval: 60
                )
                let (data, response) = try await Self.controlSession.data(for: request)
                guard let http = response as? HTTPURLResponse else {
                    throw R2Error(message: "\(context)失败：无 HTTP 响应")
                }
                if okStatuses.contains(http.statusCode) {
                    return (data, http)
                }
                let err = Self.errorFrom(status: http.statusCode, body: data, context: context)
                if !err.isRetryable || attempt == maxAttempts {
                    throw err
                }
                lastError = err
            } catch let err as R2Error {
                throw err
            } catch {
                if Task.isCancelled || (error as? URLError)?.code == .cancelled {
                    throw R2Error(message: "已取消")
                }
                let err = R2Error(message: "\(context)失败：\(error.localizedDescription)")
                if attempt == maxAttempts { throw err }
                lastError = err
            }
            let delay = UInt64(min(16, 1 << (attempt - 1)))
            try? await Task.sleep(nanoseconds: delay * 1_000_000_000)
        }
        throw lastError ?? R2Error(message: "\(context)失败")
    }

    // MARK: - S3 operations

    func headBucketStatus() async throws -> Int {
        let request = signedRequest(method: "HEAD", key: nil, timeoutInterval: 30)
        let (_, response) = try await Self.controlSession.data(for: request)
        return (response as? HTTPURLResponse)?.statusCode ?? 0
    }

    func headObject(key: String) async throws -> Int64? {
        let (data, http) = try await perform(
            method: "HEAD",
            key: key,
            context: "检查文件",
            okStatuses: [200, 404],
            maxAttempts: 3
        )
        if http.statusCode == 404 { return nil }
        if http.statusCode == 200 {
            if let len = http.value(forHTTPHeaderField: "Content-Length"),
               let size = Int64(len) {
                return size
            }
            return http.expectedContentLength >= 0 ? http.expectedContentLength : 0
        }
        throw Self.errorFrom(status: http.statusCode, body: data, context: "检查文件")
    }

    func createMultipartUpload(key: String) async throws -> String {
        let (data, _) = try await perform(
            method: "POST",
            key: key,
            query: [("uploads", nil)],
            context: "创建分片上传"
        )
        let xml = String(data: data, encoding: .utf8) ?? ""
        guard let uploadID = Self.xmlValue("UploadId", in: xml), !uploadID.isEmpty else {
            throw R2Error(message: "创建分片上传失败：响应中缺少 UploadId")
        }
        return uploadID
    }

    func listParts(key: String, uploadID: String) async throws -> [Int: String] {
        var result: [Int: String] = [:]
        var marker: String?
        while true {
            var query: [(String, String?)] = [("uploadId", uploadID)]
            if let marker {
                query.append(("part-number-marker", marker))
            }
            let (data, _) = try await perform(
                method: "GET",
                key: key,
                query: query,
                context: "读取已传分片"
            )
            let xml = String(data: data, encoding: .utf8) ?? ""
            for block in xml.components(separatedBy: "<Part>").dropFirst() {
                if let numStr = Self.xmlValue("PartNumber", in: block),
                   let num = Int(numStr),
                   let etag = Self.xmlValue("ETag", in: block), !etag.isEmpty {
                    result[num] = etag
                }
            }
            if Self.xmlValue("IsTruncated", in: xml) == "true",
               let next = Self.xmlValue("NextPartNumberMarker", in: xml),
               !next.isEmpty, next != marker {
                marker = next
            } else {
                return result
            }
        }
    }

    func completeMultipartUpload(
        key: String,
        uploadID: String,
        parts: [(number: Int, etag: String)]
    ) async throws {
        var xml = "<CompleteMultipartUpload>"
        for part in parts.sorted(by: { $0.number < $1.number }) {
            xml += "<Part><PartNumber>\(part.number)</PartNumber>"
            xml += "<ETag>\(Self.xmlEscape(part.etag))</ETag></Part>"
        }
        xml += "</CompleteMultipartUpload>"

        let (data, _) = try await perform(
            method: "POST",
            key: key,
            query: [("uploadId", uploadID)],
            body: Data(xml.utf8),
            contentType: "application/xml",
            context: "合并分片",
            maxAttempts: 4
        )
        // S3 quirk: Complete can return HTTP 200 with an <Error> body.
        let text = String(data: data, encoding: .utf8) ?? ""
        if text.contains("<Error>") || text.contains("<Error ") {
            throw Self.errorFrom(status: 200, body: data, context: "合并分片")
        }
    }

    func abortMultipartUpload(key: String, uploadID: String) async throws {
        _ = try await perform(
            method: "DELETE",
            key: key,
            query: [("uploadId", uploadID)],
            context: "取消分片上传",
            okStatuses: [200, 204, 404],
            maxAttempts: 3
        )
    }

    func putObject(key: String, body: Data) async throws {
        _ = try await perform(
            method: "PUT",
            key: key,
            body: body,
            contentType: "application/octet-stream",
            context: "上传"
        )
    }

    /// Signed GET request for downloading an object via URLSessionDownloadTask.
    func signedGetObjectRequest(key: String, timeoutInterval: TimeInterval = 300) -> URLRequest {
        signedRequest(
            method: "GET",
            key: key,
            query: [],
            body: nil,
            payloadHash: Self.sha256Hex(Data()),
            timeoutInterval: timeoutInterval
        )
    }

    /// List objects in the bucket using S3 ListObjectsV2 (handles pagination).
    func listObjectsV2(prefix: String? = nil, maxKeys: Int = 1000) async throws -> [R2Object] {
        var objects: [R2Object] = []
        var continuationToken: String?
        let normalizedPrefix = prefix?.trimmingCharacters(in: CharacterSet(charactersIn: "/ "))
        let effectivePrefix: String? = {
            guard let p = normalizedPrefix, !p.isEmpty else { return nil }
            return p.hasSuffix("/") ? p : p + "/"
        }()

        while true {
            var query: [(String, String?)] = [
                ("list-type", "2"),
                ("max-keys", String(maxKeys)),
            ]
            if let effectivePrefix {
                query.append(("prefix", effectivePrefix))
            }
            if let continuationToken {
                query.append(("continuation-token", continuationToken))
            }

            let (data, _) = try await perform(
                method: "GET",
                key: nil,
                query: query,
                context: "读取桶内文件列表"
            )
            let xml = String(data: data, encoding: .utf8) ?? ""
            for block in xml.components(separatedBy: "<Contents>").dropFirst() {
                guard let key = Self.xmlValue("Key", in: block), !key.isEmpty else { continue }
                let size = Int64(Self.xmlValue("Size", in: block) ?? "0") ?? 0
                let lastModifiedStr = Self.xmlValue("LastModified", in: block)
                let lastModified = lastModifiedStr.flatMap { Self.parseISO8601($0) }
                let etag = Self.xmlValue("ETag", in: block)
                objects.append(R2Object(
                    key: key,
                    size: size,
                    lastModified: lastModified,
                    etag: etag
                ))
            }

            if Self.xmlValue("IsTruncated", in: xml) == "true",
               let next = Self.xmlValue("NextContinuationToken", in: xml),
               !next.isEmpty, next != continuationToken {
                continuationToken = next
            } else {
                break
            }
        }

        return objects.sorted { a, b in
            if let da = a.lastModified, let db = b.lastModified, da != db {
                return da > db
            }
            return a.key < b.key
        }
    }

    private static let isoFormatterWithFractional: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return f
    }()

    private static let isoFormatterBasic: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime]
        return f
    }()

    private static func parseISO8601(_ string: String) -> Date? {
        isoFormatterWithFractional.date(from: string) ?? isoFormatterBasic.date(from: string)
    }
}

struct R2Object: Identifiable, Equatable {
    var key: String
    var size: Int64
    var lastModified: Date?
    var etag: String?

    var id: String { key }
    var fileName: String {
        (key as NSString).lastPathComponent
    }
}

