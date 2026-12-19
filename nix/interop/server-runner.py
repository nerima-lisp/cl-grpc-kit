import importlib
import os
from pathlib import Path
import queue
import select
import subprocess
import sys
import tempfile
import time

import grpc
from grpc_tools import protoc


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def exercise(stub, pb):
    require(stub.Unary(pb.Message(value=8), timeout=10).value == 9, "invalid unary response")
    print("PASS unary", flush=True)
    require([(m.value, m.sequence) for m in stub.ServerStream(pb.Message(value=13), timeout=10)] == [(13, i) for i in range(3)],
            "invalid server streaming responses")
    print("PASS server streaming", flush=True)
    require(stub.ClientStream(iter(pb.Message(value=i) for i in (2, 3, 5)), timeout=10).value == 10,
            "invalid client streaming response")
    print("PASS client streaming", flush=True)
    pending = queue.Queue()

    def requests():
        while True:
            item = pending.get(timeout=15)
            if item is None:
                return
            yield pb.Message(value=item)

    responses = stub.Bidi(requests(), timeout=30)
    try:
        for i in range(100):
            pending.put(i)
            require(next(responses).value == i + 1, f"invalid bidi response {i}")
        pending.put(None)
        require(list(responses) == [], "extra bidi response")
    finally:
        responses.cancel()
    print("PASS bidi 100 ping-pongs", flush=True)


def exercise_memory(stub, pb):
    count = 0
    for count, message in enumerate(stub.Bulk(pb.Empty(), timeout=180), start=1):
        require(message.sequence == count - 1 and message.payload == b"\xa5" * 1024,
                f"invalid bulk response {count}")
    require(count == 102400, f"expected 102400 bulk responses, received {count}")
    print("PASS NFR-2 server streaming memory", flush=True)


def exercise_error(stub, pb):
    try:
        stub.Error(pb.Empty(), timeout=10)
    except grpc.RpcError as error:
        require(error.code() == grpc.StatusCode.UNKNOWN, f"unexpected status: {error.code()}")
        require("private handler error" not in error.details(), "handler error text leaked")
        print("PASS unknown error without leaked details", flush=True)
        return
    raise RuntimeError("handler error returned success")


def run_server(root, pb, pb_grpc, mode, cert, key, case, shutdown="internal"):
    process = subprocess.Popen([os.environ["INTEROP_SBCL"], "--script", str(root / "lisp-server.lisp"),
                                mode, str(cert), str(key), shutdown], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    try:
        deadline = time.monotonic() + 60
        output = b""
        while b"PORT " not in output:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([process.stdout], [], [], remaining)[0]:
                raise RuntimeError("server startup timed out")
            chunk = os.read(process.stdout.fileno(), 4096)
            if not chunk:
                raise RuntimeError(f"server exited before startup: {output!r}")
            output += chunk
        while b"\n" not in output[output.index(b"PORT "):]:
            if not select.select([process.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                raise RuntimeError("server port timed out")
            chunk = os.read(process.stdout.fileno(), 4096)
            if not chunk:
                raise RuntimeError("server exited while reporting port")
            output += chunk
        port = int(output.split(b"PORT ", 1)[1].splitlines()[0])
        target = f"127.0.0.1:{port}"
        if mode == "tls":
            channel = grpc.secure_channel(target, grpc.ssl_channel_credentials(cert.read_bytes()))
        else:
            channel = grpc.insecure_channel(target)
        with channel:
            grpc.channel_ready_future(channel).result(timeout=10)
            print(f"Testing grpcio client -> cl-grpc-kit server ({mode})", flush=True)
            case(pb_grpc.TestStub(channel), pb)
    finally:
        if process.poll() is None:
            process.stdin.write(b"\n")
            process.stdin.flush()
            started = time.monotonic()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise RuntimeError(f"{mode} {shutdown} server shutdown exceeded 20 seconds")
            elapsed = time.monotonic() - started
            print(f"{mode} {shutdown} server shutdown: {elapsed:.3f} seconds", flush=True)
            if elapsed > 5:
                raise RuntimeError(f"{mode} {shutdown} server shutdown took {elapsed:.3f} seconds")
        if process.returncode:
            raise RuntimeError(f"server exited with status {process.returncode}")
        process.stdin.close()
        process.stdout.close()


def main():
    root = Path(os.environ["INTEROP_ROOT"])
    with tempfile.TemporaryDirectory(prefix="cl-grpc-server-interop-") as tmp:
        directory = Path(tmp)
        if protoc.main(["protoc", f"-I{root}", f"--python_out={tmp}", f"--grpc_python_out={tmp}", str(root / "interop.proto")]):
            raise RuntimeError("protobuf generation failed")
        sys.path.insert(0, tmp)
        pb = importlib.import_module("interop_pb2")
        pb_grpc = importlib.import_module("interop_pb2_grpc")
        key, cert = directory / "key.pem", directory / "cert.pem"
        openssl = os.environ["INTEROP_OPENSSL"]
        subprocess.run([openssl, "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(key)], check=True)
        subprocess.run([openssl, "req", "-new", "-x509", "-key", str(key), "-days", "1", "-subj", "/CN=localhost",
                        "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-addext", "basicConstraints=critical,CA:FALSE",
                        "-addext", "keyUsage=critical,digitalSignature", "-addext", "extendedKeyUsage=serverAuth", "-out", str(cert)], check=True)
        failures = []
        for mode in ("h2c", "tls"):
            for case in (exercise, exercise_memory, exercise_error):
                try:
                    run_server(root, pb, pb_grpc, mode, cert, key, case)
                except Exception as error:
                    print(f"FAIL {mode} {case.__name__}: {error!r}", file=sys.stderr, flush=True)
                    failures.append(f"{mode} {case.__name__}")
        try:
            run_server(root, pb, pb_grpc, "tls", cert, key, exercise_error, shutdown="public")
        except Exception as error:
            print(f"FAIL tls public shutdown: {error!r}", file=sys.stderr, flush=True)
            failures.append("tls public shutdown")
        if failures:
            raise RuntimeError(f"server interoperability failed: {', '.join(failures)}")


if __name__ == "__main__":
    main()
