import importlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from grpc_tools import protoc

from server import start


def main():
    root = Path(os.environ["INTEROP_ROOT"])
    with tempfile.TemporaryDirectory(prefix="cl-grpc-interop-") as output:
        if protoc.main(["protoc", f"-I{root}", f"--python_out={output}",
                        f"--grpc_python_out={output}", str(root / "interop.proto")]):
            raise RuntimeError("protobuf generation failed")
        sys.path.insert(0, output)
        pb = importlib.import_module("interop_pb2")
        pb_grpc = importlib.import_module("interop_pb2_grpc")
        server, port, cancelled = start(pb, pb_grpc)
        try:
            result = subprocess.run([os.environ["INTEROP_SBCL"], "--script", str(root / "client-runner.lisp"), str(port)],
                                    timeout=600)
            if not cancelled.wait(2):
                raise RuntimeError("server did not observe deadline cancellation")
            print("PASS server observed deadline cancellation", flush=True)
            if result.returncode:
                raise subprocess.CalledProcessError(result.returncode, result.args)
        finally:
            server.stop(0).wait(timeout=5)


if __name__ == "__main__":
    main()
