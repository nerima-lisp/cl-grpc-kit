(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message oneof-example
  (oneof-a 1 :int32 :oneof choice)
  (oneof-b 2 :string :oneof choice))

(cl-weave:describe "protobuf oneof selection"
  (cl-weave:it "replaces the prior selected field when assigning another"
    (let ((message (make-instance (quote oneof-example) :oneof-a 1)))
      (setf (oneof-b message) "x")
      (let* ((wire (grpc-kit/protobuf::encode-message message))
             (expected (make-array 3 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (18 1 120)))))
        (cl-weave:expect (equalp wire expected) :to-be-truthy))))
  (cl-weave:it "uses the last selected field in initargs"
    (let* ((message (make-instance (quote oneof-example) :oneof-a 1 :oneof-b "x"))
           (wire (grpc-kit/protobuf::encode-message message))
           (expected (make-array 3 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (18 1 120)))))
      (cl-weave:expect (equalp wire expected) :to-be-truthy))))
