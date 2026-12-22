import argparse
import json
import socket
import ssl
import threading
from pathlib import Path


def create_listener(host, port, version, cert_dir):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = version
    context.maximum_version = version
    context.set_ciphers("ALL:@SECLEVEL=0")
    context.load_cert_chain(cert_dir / "server.pem", cert_dir / "server.key")
    listener = socket.create_server((host, port))
    return listener, context


def serve(listener, context):
    while True:
        raw, _ = listener.accept()
        threading.Thread(target=echo, args=(context, raw), daemon=True).start()


def echo(context, raw):
    try:
        with context.wrap_socket(raw, server_side=True) as peer:
            while data := peer.recv(4096):
                peer.sendall(data)
    except (OSError, ssl.SSLError):
        raw.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--cert-dir", type=Path, default=Path("/certs"))
    parser.add_argument("--tls12-port", type=int, default=9443)
    parser.add_argument("--tls13-port", type=int, default=9444)
    parser.add_argument("--legacy-port", type=int, default=9445)
    parser.add_argument("--ready-file", type=Path)
    args = parser.parse_args()
    listeners = [
        create_listener(args.host, port, version, args.cert_dir)
        for port, version in [
            (args.tls12_port, ssl.TLSVersion.TLSv1_2),
            (args.tls13_port, ssl.TLSVersion.TLSv1_3),
            (args.legacy_port, ssl.TLSVersion.TLSv1_1),
        ]
    ]
    for listener, context in listeners:
        threading.Thread(target=serve, args=(listener, context), daemon=True).start()
    if args.ready_file:
        args.ready_file.write_text(json.dumps({
            name: listener.getsockname()[1]
            for name, (listener, _) in zip(
                ["STDX_TLS12_PORT", "STDX_TLS13_PORT", "STDX_LEGACY_PORT"], listeners
            )
        }), encoding="utf-8")
    threading.Event().wait()
