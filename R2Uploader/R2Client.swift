import Foundation
import CryptoKit

struct R2Error: Error, CustomStringConvertible {
    var message: String
    var status: Int?
    var code: String?
    var description: String { message }

    var isRetryable: Bool {
        if let status {
            return status == 408 || status == 429 || status >= 500
        }
        return true // network-level failure
    }
}

/// Direct S3-API client for one Cloudflare R2 bucket.
/// Path-style: https://<account>.r2.cloudflarestorage.com/<bucket>/<key>
/// Region "auto", service "s3", hand-rolled SigV4 with a real payload hash.
/// No Worker relay anywhere: parts go straight from the phone to R2, which
/// is what makes 20GB files possible at all.
struct R2Client {
    let config: R2Config

    private var host: String { "\(config.accountID).r2.cloudflarestorage.com" }

    // MARK: - SigV4 primitives (mirrored by tools/sigv4_check.py)

    static func percentEncode(_ s: String) -> String {
        // RFC 3986 unreserved only: A-Za-z0-9 - . _ ~
        var out = ""
        for byte in s.utf8 {
            let c = Character(UnicodeScalar(byte))
            if c.isASCII && (c.isLetter || c.isNumber || c == "-" || c == "." || c == "_" || c == "~") {
                out.append(c)
            } else {
                out += String(format: "%%%02X", byte)
            }
        }
        return out
    }

    static func canonicalURI(bucket: String, key: String?) -> String {
        var path = "/" + percentEncode(bucket)
        if let key, !key.isEmpty {
            for segment in key.split(separator: "/", omittingEmptySubsequences: false) {
                path += "/" + percentEncode(String(segment))
            }
        }
        return path
    }

    static func canonicalQuery(_ query: [(String, String?)]) -> String {
        var pairs: [(String, String)] = []
        for item in query {
            pairs.append((percentEncode(item.0), percentEncode(item.1 ?? "")))
        }
        pairs.sort { (a: (String, String), b: (String, String)) -> Bool in
            if a.0 != b.0 { return a.0 < b.0 }
            return a.1 < b.1
        }
        var parts: [String] = []
        for pair in pairs {
            parts.append(pair.0 + "=" + pair.1)
        }
        return parts.joined(separator: "&")
    }

    static func sha256Hex(_ data: Data) -> String {
        SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined()
    }

    private static func hmac(_ key: Data, _ message: String) -> Data {
        Data(Array(HMAC<SHA256>.authenticationCode(for: Data(message.utf8),
                                                  using: SymmetricKey(data: key))))
    }

    func signedRequest(method: String, key: String?,
                       query: [(String, String?)] = [], body: Data? = nil) -> URLRequest {
        signedRequest(method: method, key: key, query: query,
                      payloadHash: Self.sha256Hex(body ?? Data()), body: body)
    }

    /// Signed UploadPart request for a part file uploaded by a background
    /// URLSession: the payload hash was computed while slicing the part to
    /// disk, so the body itself is never loaded into memory here.
    func signedUploadPartRequest(key: String, uploadID: String, number: Int,
                                 payloadHash: String, contentLength: Int64) -> URLRequest {
        var request = signedRequest(
            method: "PUT", key: key,
            query: [("partNumber", String(number)), ("uploadId", uploadID)],
            payloadHash: payloadHash, body: nil)
        request.setValue(String(contentLength), forHTTPHeaderField: "Content-Length")
        request.timeoutInterval = 3600
        return request
    }

    private func signedRequest(method: String, key: String?,
                               query: [(String, String?)],
                               payloadHash: String, body: Data?) -> URLRequest {
        let payload = body ?? Data()

        let now = Date()
        let amzFormatter = DateFormatter()
        amzFormatter.locale = Locale(identifier: "en_US_POSIX")
        amzFormatter.timeZone = TimeZone(secondsFromGMT: 0)
        amzFormatter.dateFormat = "yyyyMMdd'T'HHmmss'Z'"
        let amzDate = amzFormatter.string(from: now)
        let dateStamp = String(amzDate.prefix(8))

        let uri = Self.canonicalURI(bucket: config.bucket, key: key)
        let queryString = Self.canonicalQuery(query)
        let canonicalHeaders = "host:\(host)\nx-amz-content-sha256:\(payloadHash)\nx-amz-date:\(amzDate)\n"
        let signedHeaders = "host;x-amz-content-sha256;x-amz-date"
        let canonicalRequest = [method, uri, queryString, canonicalHeaders,
                                signedHeaders, payloadHash].joined(separator: "\n")

        let scope = "\(dateStamp)/auto/s3/aws4_request"
        let stringToSign = ["AWS4-HMAC-SHA256", amzDate, scope,
                            Self.sha256Hex(Data(canonicalRequest.utf8))].joined(separator: "\n")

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
        if !queryString.isEmpty { components.percentEncodedQuery = queryString }

        // A malformed Account ID must fail as a network error, not crash.
        var request = URLRequest(url: components.url
                                 ?? URL(string: "https://invalid.invalid")!)
        request.httpMethod = method
        request.setValue(host, forHTTPHeaderField: "host")
        request.setValue(payloadHash, forHTTPHeaderField: "x-amz-content-sha256")
        request.setValue(amzDate, forHTTPHeaderField: "x-amz-date")
        request.setValue("AWS4-HMAC-SHA256 Credential=\(config.accessKeyID)/\(scope), "
                         + "SignedHeaders=\(signedHeaders), Signature=\(signature)",
                         forHTTPHeaderField: "Authorization")
        if body != nil { request.httpBody = payload }
        request.timeoutInterval = 300
        return request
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
        if let code { text += "，\(code)" }
        if let message, !message.isEmpty { text += "，\(message)" }
        if status == 403 {
            text += "（检查 Account ID、Access Key/Secret 是否正确，令牌是否只限这个桶且为 Object Read & Write）"
        }
        return R2Error(message: text, status: status, code: code)
    }

    // MARK: - Transport

    /// Small control-plane requests, retried on network/5xx failures.
    func perform(method: String, key: String?, query: [(String, String?)] = [],
                 body: Data? = nil, context: String,
                 okStatuses: Set<Int> = [200, 204]) async throws -> (Data, HTTPURLResponse) {
        var lastError: R2Error?
        for attempt in 1...3 {
            if Task.isCancelled { throw R2Error(message: "已取消") }
            do {
                let request = signedRequest(method: method, key: key, query: query, body: body)
                let (data, response) = try await URLSession.shared.data(for: request)
                guard let http = response as? HTTPURLResponse else {
                    throw R2Error(message: "\(context)失败：无 HTTP 响应")
                }
                if okStatuses.contains(http.statusCode) { return (data, http) }
                let err = Self.errorFrom(status: http.statusCode, body: data, context: context)
                if !err.isRetryable || attempt == 3 { throw err }
                lastError = err
            } catch let err as R2Error {
                throw err
            } catch {
                if Task.isCancelled || (error as? URLError)?.code == .cancelled {
                    throw R2Error(message: "已取消")
                }
                let err = R2Error(message: "\(context)失败：\(error.localizedDescription)")
                if attempt == 3 { throw err }
                lastError = err
            }
            try? await Task.sleep(nanoseconds: UInt64(attempt) * 1_000_000_000)
        }
        throw lastError ?? R2Error(message: "\(context)失败")
    }

    // MARK: - Operations

    /// Returns HTTP status of HeadBucket (200 = bucket reachable).
    func headBucketStatus() async throws -> Int {
        let request = signedRequest(method: "HEAD", key: nil)
        let (_, response) = try await URLSession.shared.data(for: request)
        return (response as? HTTPURLResponse)?.statusCode ?? 0
    }

    /// Object size if it exists, nil if 404. Throws on other errors.
    func headObject(key: String) async throws -> Int64? {
        let request = signedRequest(method: "HEAD", key: key)
        let (data, response) = try await URLSession.shared.data(for: request)
        guard let http = response as? HTTPURLResponse else {
            throw R2Error(message: "检查文件失败：无 HTTP 响应")
        }
        if http.statusCode == 404 { return nil }
        if http.statusCode == 200 {
            if let len = http.value(forHTTPHeaderField: "Content-Length"),
               let size = Int64(len) { return size }
            return http.expectedContentLength >= 0 ? http.expectedContentLength : 0
        }
        throw Self.errorFrom(status: http.statusCode, body: data, context: "检查文件")
    }

    func createMultipartUpload(key: String) async throws -> String {
        let (data, _) = try await perform(method: "POST", key: key,
                                          query: [("uploads", nil)],
                                          context: "创建分片上传")
        let xml = String(data: data, encoding: .utf8) ?? ""
        guard let uploadID = Self.xmlValue("UploadId", in: xml), !uploadID.isEmpty else {
            throw R2Error(message: "创建分片上传失败：响应里没有 UploadId")
        }
        return uploadID
    }

    func listParts(key: String, uploadID: String) async throws -> [Int: String] {
        var result: [Int: String] = [:]
        var marker: String?
        while true {
            var query: [(String, String?)] = [("uploadId", uploadID)]
            if let marker { query.append(("part-number-marker", marker)) }
            let (data, _) = try await perform(method: "GET", key: key, query: query,
                                              context: "读取已传分片")
            let xml = String(data: data, encoding: .utf8) ?? ""
            for block in xml.components(separatedBy: "<Part>").dropFirst() {
                if let numStr = Self.xmlValue("PartNumber", in: block),
                   let num = Int(numStr),
                   let etag = Self.xmlValue("ETag", in: block) {
                    result[num] = etag
                }
            }
            if Self.xmlValue("IsTruncated", in: xml) == "true",
               let next = Self.xmlValue("NextPartNumberMarker", in: xml), !next.isEmpty {
                marker = next
            } else {
                return result
            }
        }
    }

    func completeMultipartUpload(key: String, uploadID: String,
                                 parts: [(number: Int, etag: String)]) async throws {
        var xml = "<CompleteMultipartUpload>"
        for part in parts.sorted(by: { $0.number < $1.number }) {
            xml += "<Part><PartNumber>\(part.number)</PartNumber>"
            xml += "<ETag>\(Self.xmlEscape(part.etag))</ETag></Part>"
        }
        xml += "</CompleteMultipartUpload>"
        let (data, _) = try await perform(method: "POST", key: key,
                                          query: [("uploadId", uploadID)],
                                          body: Data(xml.utf8),
                                          context: "完成分片上传")
        // S3 quirk: Complete can return HTTP 200 with an <Error> body.
        let text = String(data: data, encoding: .utf8) ?? ""
        if text.contains("<Error>") || text.contains("<Error ") {
            throw Self.errorFrom(status: 200, body: data, context: "完成分片上传")
        }
    }

    func abortMultipartUpload(key: String, uploadID: String) async throws {
        _ = try await perform(method: "DELETE", key: key,
                              query: [("uploadId", uploadID)],
                              context: "取消分片上传", okStatuses: [200, 204, 404])
    }

    func putObject(key: String, body: Data) async throws {
        _ = try await perform(method: "PUT", key: key, body: body, context: "上传")
    }
}

