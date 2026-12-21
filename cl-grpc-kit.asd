(in-package #:asdf-user)

(asdf:defsystem "cl-grpc-kit"
  :description "gRPC client and server for Common Lisp"
  :version "0.1.0"
  :license "MIT"
  :depends-on ("cl-deflate-kit" "cl-codec-kit" "cl-http-kit/http2" "cl-http-kit/network" "cl-http-kit/tls")
  :pathname "src"
  :serial t
  :components ((:file "package")
               (:file "protobuf-wire") (:file "protobuf-schema")
               (:file "protobuf-base") (:file "protobuf-oneof")
               (:file "protobuf-scalar") (:file "protobuf-map")
               (:file "protobuf-message") (:file "status")
               (:file "status-codes") (:file "metadata")
               (:file "timeout") (:file "framing") (:file "compression")
               (:file "client-adapter") (:file "client")
               (:file "service") (:file "http-adapter") (:file "server")
               (:file "server-call") (:file "server-run"))
  :in-order-to ((test-op (test-op "cl-grpc-kit/test"))))

(asdf:defsystem "cl-grpc-kit/test"
  :description "Test system for cl-grpc-kit"
  :version "0.1.0"
  :license "MIT"
  :depends-on ("cl-grpc-kit" "cl-weave")
  :pathname "t"
  :serial t
  :components ((:file "package")
               (:file "protobuf-wire-test") (:file "protobuf-schema-test")
               (:file "protobuf-scalar-test") (:file "protobuf-message-test")
               (:file "protobuf-presence-test") (:file "protobuf-input-test")
               (:file "protobuf-fixture-test") (:file "protobuf-merge-test")
               (:file "protobuf-edge-test") (:file "protobuf-oneof-test")
               (:file "protobuf-enum-test") (:file "protobuf-property-test")
               (:file "protobuf-roundtrip-test") (:file "protobuf-depth-test")
               (:file "protobuf-long-test") (:file "protobuf-public-test")
               (:file "status-test") (:file "status-code-test")
               (:file "timeout-test") (:file "metadata-test")
               (:file "framing-test") (:file "framing-multi-test")
               (:file "compression-test") (:file "compression-input-limit-test")
               (:file "client-test") (:file "client-control-test")
               (:file "service-test") (:file "server-test")
               (:file "shutdown-diagnostic-test")
               (:file "server-stop-test") (:file "server-status-test")
               (:file "server-cancel-test")
               (:file "adapter-integration-test")
               (:file "server-control-test")
               (:file "tls-server-test") (:file "tls-integration-test"))
  :perform (test-op (operation component)
             (declare (ignore operation component))
             (uiop:symbol-call "GRPC-KIT/TEST" "RUN-TESTS")))
