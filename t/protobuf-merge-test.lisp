(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message merge-child
  (merge-a 1 :int32)
  (merge-b 2 :int32))
(grpc-kit/protobuf::define-message merge-parent
  (merge-child-value 1 (:message merge-child)))

(cl-weave:describe "protobuf message merge"
  (cl-weave:it "merges repeated occurrences of a singular message"
    (let* ((wire (make-array 8 :element-type (quote (unsigned-byte 8))
                              :initial-contents (quote (10 2 8 7 10 2 16 9))))
           (parent (grpc-kit/protobuf::decode-message (quote merge-parent) wire))
           (child (merge-child-value parent)))
      (cl-weave:expect (= (merge-a child) 7) :to-be-truthy)
      (cl-weave:expect (= (merge-b child) 9) :to-be-truthy))))
