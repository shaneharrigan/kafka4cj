"""Test-only OpenSSL/Python TLS peers; no external dependency in the Cangjie client.

Run from the SDK shell: python kafka4cj\\src\\security\\tls\\interop.py
Requires Python's ssl and an openssl command (or --openssl PATH).
Generated assets live under ignored target-tls\\interop-work-PID-NONCE, never src.
The harness removes only its own exact work directory in finally.
"""

import argparse
import hashlib
import hmac
import os
from pathlib import Path
import shutil
import socket
import ssl
import struct
import subprocess
import threading


def listener():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    sock.settimeout(90)
    return sock


def exact(sock, size):
    data = b""
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise EOFError("test peer disconnected")
        data += part
    return data


def record(sock):
    header = exact(sock, 5)
    return header, exact(sock, int.from_bytes(header[3:], "big"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--openssl", default=shutil.which("openssl") or
                        r"C:\Program Files\Git\mingw64\bin\openssl.exe")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[3]
    work = root / "target-tls" / ("interop-work-" + str(os.getpid()) + "-" + os.urandom(4).hex())
    work.mkdir(parents=True)
    listeners = []
    threads = []
    failures = []
    negotiated = []
    try:
        subprocess.run([args.openssl, "req", "-x509", "-newkey", "rsa:2048",
                        "-sha256", "-nodes", "-days", "1", "-subj", "/CN=localhost",
                        "-keyout", str(work / "key.pem"), "-out", str(work / "cert.pem")],
                       check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run([args.openssl, "x509", "-in", str(work / "cert.pem"),
                        "-outform", "DER", "-out", str(work / "cert.der")], check=True)
        (work / "entropy.bin").write_bytes(os.urandom(65536))
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = context.maximum_version = ssl.TLSVersion.TLSv1_2
        context.set_ciphers("AES128-GCM-SHA256")
        context.load_cert_chain(work / "cert.pem", work / "key.pem")
        context.keylog_filename = str(work / "test-only.keys")
        modern = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        modern.minimum_version = ssl.TLSVersion.TLSv1_3
        modern.load_cert_chain(work / "cert.pem", work / "key.pem")

        def start(fn):
            server = listener()
            listeners.append(server)

            def run():
                try:
                    fn(server)
                except Exception as error:
                    failures.append(repr(error))

            thread = threading.Thread(target=run, daemon=True)
            threads.append(thread)
            thread.start()
            return server.getsockname()[1]

        def echo(server):
            raw, _ = server.accept()
            raw.settimeout(20)
            with context.wrap_socket(raw, server_side=True) as peer:
                negotiated.append(peer.cipher())
                data = exact(peer, 70000)
                assert data == bytes(i % 251 for i in range(70000))
                for pos in range(0, len(data), 311):
                    peer.sendall(data[pos:pos + 311])
                with peer.unwrap():
                    pass

        def fragmented_echo(server):
            upstream = listener()
            listeners.append(upstream)

            def upstream_echo():
                try:
                    echo(upstream)
                except Exception as error:
                    failures.append(repr(error))

            worker = threading.Thread(target=upstream_echo, daemon=True)
            worker.start()
            client, _ = server.accept()
            target = socket.create_connection(upstream.getsockname(), timeout=20)
            client.settimeout(20)

            def pump_client():
                try:
                    while True:
                        chunk = client.recv(65536)
                        if not chunk:
                            break
                        target.sendall(chunk)
                except OSError:
                    pass
                finally:
                    try:
                        target.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass

            pump = threading.Thread(target=pump_client, daemon=True)
            pump.start()
            try:
                protected = False
                while True:
                    try:
                        header, body = record(target)
                    except EOFError:
                        break
                    if not protected and header[0] == 22:
                        for pos in range(0, len(body), 7):
                            fragment = body[pos:pos + 7]
                            frame = header[:3] + struct.pack("!H", len(fragment)) + fragment
                            client.sendall(frame[:2])
                            client.sendall(frame[2:])
                    else:
                        client.sendall(header + body)
                    if header[0] == 20:
                        protected = True
            finally:
                client.close()
                target.close()
                worker.join(25)
                pump.join(25)

        def pin_failure(server):
            raw, _ = server.accept()
            raw.settimeout(20)
            try:
                with context.wrap_socket(raw, server_side=True):
                    raise AssertionError("incorrect pin was accepted")
            except (ssl.SSLError, ConnectionError):
                pass

        def prf(secret, label, seed, size):
            seed = label + seed
            result = b""
            a = seed
            while len(result) < size:
                a = hmac.digest(secret, a, "sha256")
                result += hmac.digest(secret, a + seed, "sha256")
            return result[:size]

        def aes_blocks(key, data):
            return subprocess.run([args.openssl, "enc", "-aes-128-ecb", "-nopad",
                                   "-K", key.hex()], input=data, capture_output=True,
                                  check=True).stdout

        def ghash(h, aad, ciphertext):
            value = 0
            material = (aad + b"\0" * (-len(aad) % 16) +
                        ciphertext + b"\0" * (-len(ciphertext) % 16) +
                        struct.pack("!QQ", len(aad) * 8, len(ciphertext) * 8))
            for pos in range(0, len(material), 16):
                x = value ^ int.from_bytes(material[pos:pos + 16], "big")
                v = int.from_bytes(h, "big")
                value = 0
                for bit in range(127, -1, -1):
                    if (x >> bit) & 1:
                        value ^= v
                    v = (v >> 1) ^ (0xe1000000000000000000000000000000 if v & 1 else 0)
            return value.to_bytes(16, "big")

        def wrong_finished(body, client_random, server_random):
            # Test fixture uses the real server's explicitly exported session key.
            # Change verify_data and authenticate it correctly, isolating the Finished check.
            for line in (work / "test-only.keys").read_text().splitlines():
                fields = line.split()
                if len(fields) == 3 and fields[0] == "CLIENT_RANDOM" and fields[1] == client_random.hex():
                    master = bytes.fromhex(fields[2])
                    break
            else:
                raise AssertionError("OpenSSL did not export test session key")
            keys = prf(master, b"key expansion", server_random + client_random, 40)
            key = keys[16:32]
            nonce = keys[36:40] + body[:8]
            assert len(body) == 40
            stream = aes_blocks(key, nonce + struct.pack("!I", 2))
            plain = bytes(a ^ b for a, b in zip(body[8:-16], stream))
            assert plain[:4] == b"\x14\0\0\x0c"
            altered = plain[:4] + bytes([plain[4] ^ 1]) + plain[5:]
            cipher = bytes(a ^ b for a, b in zip(altered, stream))
            aad = struct.pack("!QBBBH", 0, 22, 3, 3, len(plain))
            h = aes_blocks(key, b"\0" * 16)
            mask = aes_blocks(key, nonce + struct.pack("!I", 1))
            tag = bytes(a ^ b for a, b in zip(ghash(h, aad, cipher), mask))
            return body[:8] + cipher + tag

        def corrupt_finished(server, valid_tag=False):
            # Proxy a real server; corrupt its protected Finished or its verify_data.
            upstream = listener()
            listeners.append(upstream)

            def upstream_peer():
                try:
                    raw, _ = upstream.accept()
                    raw.settimeout(20)
                    with context.wrap_socket(raw, server_side=True) as peer:
                        try:
                            peer.recv(1)
                        except (ssl.SSLError, ConnectionError):
                            pass
                except Exception as error:
                    failures.append(repr(error))

            worker = threading.Thread(target=upstream_peer, daemon=True)
            worker.start()
            client, _ = server.accept()
            target = socket.create_connection(upstream.getsockname(), timeout=20)
            client.settimeout(20)
            client_header, client_hello = record(client)
            client_random = client_hello[6:38]
            target.sendall(client_header + client_hello)

            def forward_client():
                try:
                    while True:
                        chunk = client.recv(65536)
                        if not chunk:
                            break
                        target.sendall(chunk)
                except (OSError, EOFError):
                    pass
                finally:
                    try:
                        target.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass

            pump = threading.Thread(target=forward_client, daemon=True)
            pump.start()
            try:
                protected = False
                server_random = None
                while True:
                    header, body = record(target)
                    if protected:
                        body = (wrong_finished(body, client_random, server_random) if valid_tag else
                                body[:-1] + bytes([body[-1] ^ 1]))
                    elif header[0] == 22 and body[0] == 2:
                        server_random = body[6:38]
                    client.sendall(header + body)
                    if protected:
                        break
                    if header[0] == 20:
                        protected = True
            finally:
                client.close()
                target.close()
                worker.join(25)
                pump.join(25)

        def truncate(server):
            raw, _ = server.accept()
            raw.settimeout(20)
            peer = context.wrap_socket(raw, server_side=True)
            # Deliberately omit close_notify. Python ssl normally closes abruptly too.
            peer.close()

        def reject_tls12(server):
            raw, _ = server.accept()
            raw.settimeout(20)
            try:
                with modern.wrap_socket(raw, server_side=True):
                    raise AssertionError("TLS 1.3-only peer accepted TLS 1.2")
            except ssl.SSLError:
                pass

        ports = [start(fragmented_echo), start(pin_failure), start(corrupt_finished),
                 start(lambda server: corrupt_finished(server, valid_tag=True)),
                 start(truncate), start(reject_tls12)]
        (work / "ports.bin").write_bytes(struct.pack("!6H", *ports))
        env = os.environ.copy()
        env["KAFKA4CJ_TLS_INTEROP"] = str(work)
        result = subprocess.run(["cjpm", "test", r"src\security\tls",
                                 "--target-dir", "target-tls", "--no-progress",
                                 "--no-color"], cwd=root, env=env)
        for thread in threads:
            thread.join(30)
        assert not any(t.is_alive() for t in threads), "test server did not finish"
        assert not failures, failures
        assert result.returncode == 0, "Cangjie TLS test failure"
        assert negotiated and negotiated[0][:2] == ("AES128-GCM-SHA256", "TLSv1.2")
        print("Verified:", negotiated[0], "pin/Finished-corruption/truncation/version rejection")
        print("Ephemeral certificate SHA256:", hashlib.sha256((work / "cert.der").read_bytes()).hexdigest())
    finally:
        for server in listeners:
            server.close()
        if "context" in locals():
            context.keylog_filename = None
        shutil.rmtree(work)


if __name__ == "__main__":
    main()
