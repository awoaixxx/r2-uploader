#!/usr/bin/env python3
"""Offline SigV4 cross-check for the Swift R2Client.

Reimplements, in Python, exactly the canonical-request construction used in
R2Uploader/R2Client.swift (same percent-encoding set, same canonical URI /
query building, same signed headers host;x-amz-content-sha256;x-amz-date,
region "auto", service "s3", real payload hash) and asserts the pieces
against hand-computed expected strings, including a Chinese file name.
Run: python3 tools/sigv4_check.py
No real credentials: fixed dummy values only.
"""
import hashlib
import hmac

UNRESERVED = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")


def percent_encode(s: str) -> str:
    out = []
    for byte in s.encode("utf-8"):
        ch = chr(byte)
        if ch in UNRESERVED:
            out.append(ch)
        else:
            out.append("%%%02X" % byte)
    return "".join(out)


def canonical_uri(bucket: str, key: str | None) -> str:
    path = "/" + percent_encode(bucket)
    if key:
        for segment in key.split("/"):
            path += "/" + percent_encode(segment)
    return path


def canonical_query(query) -> str:
    pairs = sorted((percent_encode(k), percent_encode(v or "")) for k, v in query)
    return "&".join(f"{k}={v}" for k, v in pairs)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sign(method, bucket, key, query, body: bytes, host, access_key, secret,
         amz_date="20261226T000000Z"):
    payload_hash = sha256_hex(body)
    date_stamp = amz_date[:8]
    uri = canonical_uri(bucket, key)
    qs = canonical_query(query)
    canonical_headers = (
        f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        [method, uri, qs, canonical_headers, signed_headers, payload_hash])
    scope = f"{date_stamp}/auto/s3/aws4_request"
    string_to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amz_date, scope, sha256_hex(canonical_request.encode())])
    k = hmac.new(("AWS4" + secret).encode(), date_stamp.encode(), hashlib.sha256).digest()
    k = hmac.new(k, b"auto", hashlib.sha256).digest()
    k = hmac.new(k, b"s3", hashlib.sha256).digest()
    k = hmac.new(k, b"aws4_request", hashlib.sha256).digest()
    signature = hmac.new(k, string_to_sign.encode(), hashlib.sha256).hexdigest()
    return canonical_request, signature


def main():
    # Chinese name + space + '#', prefix folder kept as separate segment.
    uri = canonical_uri("my-bucket", "backup/中文 文件#1.mp4")
    expected = ("/my-bucket/backup/"
                "%E4%B8%AD%E6%96%87%20%E6%96%87%E4%BB%B6%231.mp4")
    assert uri == expected, uri

    # Subresource without value canonicalises to "uploads=".
    assert canonical_query([("uploads", None)]) == "uploads="
    # Sorting + encoding of uploadId specials.
    qs = canonical_query([("uploadId", "abc+def/xyz="), ("partNumber", "2")])
    assert qs == "partNumber=2&uploadId=abc%2Bdef%2Fxyz%3D", qs

    # Empty-body hash constant used for Create/Head etc.
    assert sha256_hex(b"") == (
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")

    canonical, signature = sign(
        method="PUT", bucket="my-bucket", key="backup/中文 文件#1.mp4",
        query=[("partNumber", "2"), ("uploadId", "abc+def/xyz=")],
        body=b"hello part",
        host="dummyaccount.r2.cloudflarestorage.com",
        access_key="DUMMYACCESSKEY", secret="dummysecret")
    print(canonical)
    print("Signature:", signature)
    assert len(signature) == 64
    print("sigv4_check: all assertions passed")


if __name__ == "__main__":
    main()
