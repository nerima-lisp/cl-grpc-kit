(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message edge-child
  (edge-value 1 :int32))
(grpc-kit/protobuf::define-message edge-message
  (edge-int 1 :int32)
  (edge-string 2 :string)
  (edge-map 3 (:map :string (:message edge-child)) :rule :map))
(grpc-kit/protobuf::define-message edge-empty)

(cl-weave:describe "protobuf edge cases"
  (cl-weave:it "uses proto3 defaults and handles empty messages"
    (let ((decoded (grpc-kit/protobuf::decode-message (quote edge-message)
                                                     (make-array 0 :element-type (quote (unsigned-byte 8))))))
      (cl-weave:expect (= (edge-int decoded) 0) :to-be-truthy)
      (cl-weave:expect (string= (edge-string decoded) "") :to-be-truthy)
      (cl-weave:expect (zerop (length (grpc-kit/protobuf::encode-message (make-instance (quote edge-empty)))))
                       :to-be-truthy)))
  (cl-weave:it "round-trips map message values"
    (let* ((message (make-instance (quote edge-message)))
           (table (edge-map message)))
      (setf (gethash "key" table) (make-instance (quote edge-child) :edge-value 42))
      (let* ((wire (grpc-kit/protobuf::encode-message message))
             (decoded (grpc-kit/protobuf::decode-message (quote edge-message) wire)))
        (cl-weave:expect (= (edge-value (gethash "key" (edge-map decoded))) 42) :to-be-truthy)))))
