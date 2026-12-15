(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message input-example
  (input-number 1 :uint64)
  (input-text 2 :string))

(cl-weave:describe "protobuf malformed input"
  (cl-weave:it-fuzz "returns a value or a protobuf condition"
      ((bytes (cl-weave:gen-vector (cl-weave:gen-integer :min 0 :max 255) :max-length 128)))
      (:trials 500)
    (handler-case
        (grpc-kit/protobuf::decode-message (quote input-example)
                                           (coerce bytes (quote (vector (unsigned-byte 8)))))
      (grpc-kit/protobuf::protobuf-decode-error () nil))))
