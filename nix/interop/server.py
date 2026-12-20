from concurrent import futures
import threading

import grpc


def start(pb, pb_grpc):
    cancelled = threading.Event()
    concurrent = threading.Barrier(10, timeout=10)

    class Servicer(pb_grpc.TestServicer):
        def Unary(self, request, context):
            if request.value in (99, 100):
                if request.value == 100:
                    context.set_compression(grpc.Compression.Gzip)
                return pb.Message(payload=bytes(4194305))
            return pb.Message(value=request.value + 1)

        def ServerStream(self, request, context):
            for sequence in range(3):
                yield pb.Message(value=request.value, sequence=sequence)

        def ClientStream(self, requests, context):
            return pb.Message(value=sum(request.value for request in requests))

        def Bidi(self, requests, context):
            for request in requests:
                yield pb.Message(value=request.value + 1)

        def Concurrent(self, request, context):
            concurrent.wait()
            for sequence in range(5):
                yield pb.Message(value=request.value, sequence=sequence)

        def Delay(self, request, context):
            if not context.add_callback(cancelled.set):
                raise RuntimeError("could not register termination callback")
            if not cancelled.wait(2):
                raise RuntimeError("deadline did not cancel server handler")
            return pb.Empty()

        def EmptyUnary(self, request, context):
            return pb.Empty()

        def Bulk(self, request, context):
            payload = bytes([165]) * 1024
            for sequence in range(102400):
                yield pb.Message(sequence=sequence, payload=payload)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    pb_grpc.add_TestServicer_to_server(Servicer(), server)
    port = server.add_insecure_port("127.0.0.1:0")
    if not port:
        raise RuntimeError("failed to bind grpcio server")
    server.start()
    return server, port, cancelled
