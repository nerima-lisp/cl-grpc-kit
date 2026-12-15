(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message wire-example
  (wire-count 1 :int32)
  (wire-values 2 :sint32 :rule :repeated))

(cl-weave:describe "protobuf messages"
  (cl-weave:it "round-trips packed repeated values"
    (let* ((message (make-instance (quote wire-example) :wire-count -1 :wire-values (list 3 -4 5)))
           (encoded (grpc-kit/protobuf::encode-message message))
           (decoded (grpc-kit/protobuf::decode-message (quote wire-example) encoded)))
      (cl-weave:expect (= (wire-count decoded) -1) :to-be-truthy)
      (cl-weave:expect (equal (wire-values decoded) (list 3 -4 5)) :to-be-truthy)))
  (cl-weave:it "preserves unknown fields"
    (let* ((input (make-array 2 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (24 7))))
           (decoded (grpc-kit/protobuf::decode-message (quote wire-example) input)))
      (cl-weave:expect (equalp (grpc-kit/protobuf::encode-message decoded) input) :to-be-truthy))))
