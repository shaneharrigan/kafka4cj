import socket
import ssl
import threading


def serve(port, version):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = version
    context.maximum_version = version
    context.set_ciphers("ALL:@SECLEVEL=0")
    context.load_cert_chain("/certs/server.pem", "/certs/server.key")
    listener = socket.create_server(("0.0.0.0", port))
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


for port, version in [(9443, ssl.TLSVersion.TLSv1_2), (9444, ssl.TLSVersion.TLSv1_3)]:
    threading.Thread(target=serve, args=(port, version), daemon=True).start()
serve(9445, ssl.TLSVersion.TLSv1_1)
