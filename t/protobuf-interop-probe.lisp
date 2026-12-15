(require :asdf)
(asdf:load-system "cl-grpc-kit/test")
(let* ((input (grpc-kit/test::fixture-octets "example-with-unknown.bin"))
       (message (grpc-kit/protobuf:decode-message (quote grpc-kit/test::fixture-example) input))
       (output (grpc-kit/protobuf:encode-message message)))
  (with-open-file (stream "t/fixtures/protobuf/encoded-probe.bin" :direction :output
                          :if-exists :error :element-type (quote (unsigned-byte 8)))
    (write-sequence output stream)))
