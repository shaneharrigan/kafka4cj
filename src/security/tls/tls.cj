package kafka4cj.security.tls

import std.collection.*
import std.net.*
import std.sync.*

/**
 * Exact-leaf-certificate pin policy, not CA/hostname/validity/revocation validation.
 * Enroll the 32 raw SHA-256 DER-certificate bytes out of band and bind the pin to
 * the intended broker; SNI selects a service but does not authenticate its name.
 * Entropy must return exactly n fresh, independent, uniform CSPRNG bytes or throw.
 * Requests are 32, 48, and variable RSA-padding lengths (up to 973 bytes).
 * Shared configurations require a concurrency-safe callback; never use std.random,
 * deterministic seeds, or reused random files. Callback quality cannot be verified.
 */
public class TlsConfig {
    private let pin: Array<Byte>
    let entropy: (Int64) -> Array<Byte>
    let serverName: String

    public init(certificateSha256: Array<Byte>, entropy!: (Int64) -> Array<Byte>, serverName!: String = "") {
        requireTls(certificateSha256.size == 32, "A 32-byte SHA-256 leaf certificate pin is required")
        requireTls(serverName.toArray().size <= 253, "SNI name too long")
        for (c in serverName.toArray()) {
            requireTls((c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57) || c == 45 || c == 46,
                "SNI must be an ASCII DNS name")
        }
        pin = certificateSha256.clone()
        this.entropy = entropy
        this.serverName = serverName
    }

    func verify(cert: Array<Byte>): Unit {
        requireTls(equalBytes(sha256(cert), pin), "TLS certificate pin mismatch")
    }
}

func vector(data: Array<Byte>, size: Int64): Array<Byte> {
    joined([be(UInt64(data.size), size), data])
}

func handshakeMessage(kind: UInt8, body: Array<Byte>): Array<Byte> {
    joined([[kind], vector(body, 3)])
}

func extension(kind: UInt64, body: Array<Byte>): Array<Byte> {
    joined([be(kind, 2), vector(body, 2)])
}

/**
 * Pure Cangjie TLS 1.2 TLS_RSA_WITH_AES_128_GCM_SHA256; mandatory EMS and verified
 * Finished. RSA exponent 65537, 2048..8192 bits in multiples of 256. No forward
 * secrecy, TLS 1.3, client certificates, resumption, renegotiation, or fallback.
 * Constructor owns/connects TCP and authenticates before returning. Timeout is
 * per blocking operation, not a total handshake deadline. Reconnect before 2^24
 * protected records per direction. No external crypto, FFI, or process calls.
 * Table-free/fixed-width primitives do not guarantee compiler-level constant time
 * or erasure of managed copies; this implementation is not independently audited.
 * One reader and one writer may run concurrently; each direction is serialized.
 * Protocol failures throw TlsException; socket/entropy failures may throw Exception.
 */
public class TlsSocket {
    private let socket: TcpSocket
    private let reader = Mutex()
    private let writer = Mutex()
    private let state = Mutex()
    private var closed = false
    private var peerClosed = false
    private var readCipher: Option<Gcm128> = None
    private var writeCipher: Option<Gcm128> = None
    private var readSalt = Array<Byte>()
    private var writeSalt = Array<Byte>()
    private var readSequence: UInt64 = 0
    private var writeSequence: UInt64 = 0
    private var handshakeBuffer = Array<Byte>()
    private var pending = Array<Byte>()
    private var pendingOffset: Int64 = 0

    public init(host: String, port: UInt16, config: TlsConfig, timeout!: Duration = Duration.second * 10) {
        requireTls(timeout > Duration.Zero, "TLS timeout must be positive")
        socket = TcpSocket(host, port)
        try {
            socket.readTimeout = timeout
            socket.writeTimeout = timeout
            socket.connect(timeout: timeout)
            negotiate(config)
        } catch (e: Exception) {
            abort()
            throw e
        }
    }

    private func abort(): Unit {
        synchronized(state) {
            closed = true
        }
        try {
            socket.close()
        } catch (_: Exception) {}
    }
    private func ensureOpen(): Unit {
        synchronized(state) {
            requireTls(!closed, "TLS socket is closed")
        }
    }
    private func exact(size: Int64): Array<Byte> {
        let bytes = Array<Byte>(size, repeat: 0)
        var offset: Int64 = 0
        while (offset < size) {
            let n = socket.read(bytes[offset..])
            requireTls(n > 0, "Truncated TLS connection (missing close_notify)")
            offset += n
        }
        return bytes
    }
    private func aad(sequence: UInt64, kind: UInt8, length: Int64): Array<Byte> {
        joined([be(sequence, 8), [kind, 3, 3], be(UInt64(length), 2)])
    }
    private func sendRecord(kind: UInt8, data: Array<Byte>): Unit {
        requireTls(data.size <= 16384, "TLS plaintext record too large")
        var wire = data
        if (let Some(cipher) <- writeCipher) {
            requireTls(writeSequence < 16777216, "TLS record key limit reached; reconnect")
            let explicit = be(writeSequence, 8)
            wire = joined([explicit, cipher.seal(joined([writeSalt, explicit]), aad(writeSequence, kind, data.size),
                data)])
            writeSequence++
        }
        socket.write(joined([[kind, 3, 3], vector(wire, 2)]))
    }
    private func receiveRecord(): (UInt8, Array<Byte>) {
        let header = exact(5)
        let kind = header[0]
        requireTls(kind >= 20 && kind <= 23 && header[1] == 3 && header[2] == 3, "Invalid TLS record header")
        let length = Int64(header[3]) * 256 + Int64(header[4])
        let limit: Int64 = if (readCipher.isSome()) {
            16408
        } else {
            16384
        }
        requireTls(length <= limit, "TLS record overflow")
        var data = exact(length)
        if (let Some(cipher) <- readCipher) {
            requireTls(readSequence < 16777216 && length >= 24, "Invalid protected TLS record")
            data = cipher.open(joined([readSalt, data[..8]]), aad(readSequence, kind, length - 24), data[8..])
            readSequence++
        }
        return (kind, data)
    }
    private func nextHandshake(expected: UInt8, transcript: ArrayList<Byte>): Array<Byte> {
        var records: Int64 = 0
        while (true) {
            if (handshakeBuffer.size >= 4) {
                let d = Cursor(handshakeBuffer)
                let kind = UInt8(d.number(1))
                let length = d.number(3)
                requireTls(kind == expected && length <= 524288, "Unexpected or oversized TLS handshake message")
                if (d.remaining >= length) {
                    let body = d.take(length).clone()
                    let message = handshakeBuffer[..length + 4]
                    requireTls(transcript.size + message.size <= 1048576, "TLS handshake exceeds limit")
                    transcript.add(all: message)
                    handshakeBuffer = handshakeBuffer[length + 4..].clone()
                    return body
                }
            }
            let (kind, data) = receiveRecord()
            requireTls(kind == 22 && !data.isEmpty(), "Expected TLS handshake record")
            requireTls(handshakeBuffer.size + data.size <= 540676, "TLS handshake buffer exceeds limit")
            handshakeBuffer = joined([handshakeBuffer, data])
            records++
            requireTls(records <= 4096, "Excessively fragmented TLS handshake")
        }
        throw TlsException("Unreachable handshake state")
    }
    private func serverHello(body: Array<Byte>, sni: Bool): Array<Byte> {
        let d = Cursor(body)
        requireTls(d.number(2) == 0x0303, "Only TLS 1.2 is supported")
        let random = d.take(32).clone()
        requireTls(d.vector(1).size <= 32, "Invalid TLS session ID")
        let suite = d.number(2)
        let compression = d.number(1)
        requireTls(suite == 0x009c && compression == 0, "Unsupported TLS cipher or compression")
        let extensions = Cursor(d.vector(2))
        d.end()
        let seen = HashSet<Int64>()
        while (extensions.remaining > 0) {
            let kind = extensions.number(2)
            let value = extensions.vector(2)
            requireTls(seen.add(kind), "Duplicate TLS extension")
            match (kind) {
                case 23 => requireTls(value.isEmpty(), "Invalid extended master secret extension")
                case 65281 => requireTls(equalBytes(value, [0]), "Invalid secure renegotiation extension")
                case 0 => requireTls(sni && value.isEmpty(), "Unsolicited SNI extension")
                case _ => throw TlsException("Unsupported or unsolicited TLS server extension")
            }
        }
        requireTls(seen.contains(23) && seen.contains(65281), "EMS and secure renegotiation are required")
        return random
    }
    private func certificate(body: Array<Byte>, config: TlsConfig): Array<Byte> {
        let d = Cursor(body)
        let chain = Cursor(d.vector(3))
        d.end()
        let leaf = chain.vector(3)
        requireTls(!leaf.isEmpty(), "Empty TLS certificate")
        config.verify(leaf)
        var count: Int64 = 1
        while (chain.remaining > 0) {
            requireTls(!chain.vector(3).isEmpty() && count < 16, "Invalid TLS certificate chain")
            count++
        }
        return rsaModulus(leaf)
    }
    private func negotiate(config: TlsConfig): Unit {
        let clientRandom = secureBytes(config.entropy, 32)
        let extensions = ArrayList<Byte>()
        if (!config.serverName.isEmpty()) {
            extensions.add(all: extension(0, vector(joined([[0], vector(config.serverName.toArray(), 2)]), 2)))
        }
        extensions.add(all: extension(13, [0, 2, 4, 1]))
        extensions.add(all: extension(23, []))
        extensions.add(all: extension(65281, [0]))
        let hello = handshakeMessage(1,
            joined([[3, 3], clientRandom, [0, 0, 4, 0, 0x9c, 0, 0xff, 1, 0], vector(extensions.toArray(), 2)]))
        let transcript = ArrayList<Byte>()
        transcript.add(all: hello)
        sendRecord(22, hello)
        let serverRandom = serverHello(nextHandshake(2, transcript), !config.serverName.isEmpty())
        let modulus = certificate(nextHandshake(11, transcript), config)
        requireTls(nextHandshake(14, transcript).isEmpty() && handshakeBuffer.isEmpty(), "Invalid ServerHelloDone")
        let premaster = secureBytes(config.entropy, 48)
        premaster[0] = 3
        premaster[1] = 3
        let exchange = handshakeMessage(16, vector(rsaPremaster(modulus, premaster, config.entropy), 2))
        transcript.add(all: exchange)
        sendRecord(22, exchange)
        let master = tlsPrf(premaster, "extended master secret", sha256(transcript.toArray()), 48)
        let keys = tlsPrf(master, "key expansion", joined([serverRandom, clientRandom]), 40)
        writeSalt = keys[32..36].clone()
        readSalt = keys[36..40].clone()
        sendRecord(20, [1])
        writeCipher = Some(Gcm128(keys[..16]))
        let finished = handshakeMessage(20, tlsPrf(master, "client finished", sha256(transcript.toArray()), 12))
        sendRecord(22, finished)
        transcript.add(all: finished)
        let (kind, ccs) = receiveRecord()
        requireTls(kind == 20 && equalBytes(ccs, [1]), "Expected ChangeCipherSpec")
        readCipher = Some(Gcm128(keys[16..32]))
        let expected = tlsPrf(master, "server finished", sha256(transcript.toArray()), 12)
        requireTls(equalBytes(nextHandshake(20, transcript), expected) && handshakeBuffer.isEmpty(),
            "TLS Finished verification failed")
    }

    /**
     * Reads at most buffer.size bytes. Empty buffers return zero without I/O.
     * Otherwise zero means authenticated close_notify (also on subsequent reads).
     * Raw TCP EOF/truncation throws and aborts. A peer close is acknowledged under
     * the writer lock and closes TCP. Concurrent local close may interrupt a blocked
     * read with an exception; already buffered plaintext may finish before close.
     */
    public func read(buffer: Array<Byte>): Int64 {
        if (buffer.isEmpty()) {
            return 0
        }
        synchronized(reader) {
            synchronized(state) {
                if (peerClosed) {
                    return 0
                }
            }
            ensureOpen()
            try {
                var emptyRecords: Int64 = 0
                while (pendingOffset == pending.size) {
                    if (peerClosed) {
                        return 0
                    }
                    let (kind, data) = receiveRecord()
                    if (kind == 21) {
                        requireTls(data.size == 2 && data[0] == 1 && data[1] == 0, "TLS peer alert")
                        synchronized(writer) {
                            synchronized(state) {
                                peerClosed = true
                                closed = true
                            }
                            try {
                                sendRecord(21, [1, 0])
                            } catch (_: Exception) {}
                            try {
                                socket.close()
                            } catch (_: Exception) {}
                        }
                        return 0
                    }
                    requireTls(kind == 23, "TLS renegotiation or unexpected record is forbidden")
                    pending = data
                    pendingOffset = 0
                    emptyRecords++
                    requireTls(emptyRecords <= 32, "Excessive empty TLS application records")
                }
                let count = min(buffer.size, pending.size - pendingOffset)
                for (i in 0..count) {
                    buffer[i] = pending[pendingOffset + i]
                }
                pendingOffset += count
                return count
            } catch (e: Exception) {
                abort()
                throw e
            }
        }
    }

    /** Sends all bytes under the writer lock; errors abort and propagate. */
    public func write(buffer: Array<Byte>): Unit {
        synchronized(writer) {
            ensureOpen()
            try {
                var offset: Int64 = 0
                while (offset < buffer.size) {
                    let count = min(16384, buffer.size - offset)
                    sendRecord(23, buffer[offset..offset + count])
                    offset += count
                }
            } catch (e: Exception) {
                abort()
                throw e
            }
        }
    }

    /**
     * Idempotent. Waits for the writer lock, never the reader lock, sends close_notify
     * best-effort, and closes TCP without awaiting a peer reply. Blocked writes can
     * delay close until their write timeout. New writes and non-peer-EOF reads fail.
     */
    public func close(): Unit {
        synchronized(writer) { // cjlint-ignore !P.01 Actual nested order is reader -> writer -> state; state never acquires an I/O lock.
            synchronized(state) {
                if (closed) {
                    return
                }
                closed = true
            }
            try {
                sendRecord(21, [1, 0])
            } catch (_: Exception) {}
            try {
                socket.close()
            } catch (_: Exception) {}
        }
    }
}
