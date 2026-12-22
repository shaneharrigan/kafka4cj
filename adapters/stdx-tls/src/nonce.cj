package kafka4cj_stdx_tls

import stdx.crypto.crypto.SecureRandom
import stdx.encoding.base64.toBase64String

/** Returns a fresh 256-bit CSPRNG nonce; backend failures propagate to the caller. */
public func secureScramNonce(): String {
    return toBase64String(SecureRandom().nextBytes(32))
}
