(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message presence-example
  (optional-flag 1 :bool :rule :optional)
  (oneof-count 2 :int32 :oneof selection)
  (oneof-text 3 :string :oneof selection))

(cl-weave:describe "protobuf field presence"
  (cl-weave:it "preserves an explicitly present false optional"
    (let* ((input (make-array 2 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (8 0))))
           (message (grpc-kit/protobuf::decode-message (quote presence-example) input)))
      (cl-weave:expect (equalp input (grpc-kit/protobuf::encode-message message)) :to-be-truthy)))
  (cl-weave:it "preserves an explicitly selected zero oneof"
    (let* ((input (make-array 2 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (16 0))))
           (message (grpc-kit/protobuf::decode-message (quote presence-example) input)))
      (cl-weave:expect (equalp input (grpc-kit/protobuf::encode-message message)) :to-be-truthy))))
