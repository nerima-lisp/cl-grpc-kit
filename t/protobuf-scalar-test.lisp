(in-package #:grpc-kit/test)

(cl-weave:describe "protobuf scalar wire encoding"
  (cl-weave:it "uses ten bytes for a negative int32"
    (let ((output (make-array 0 :element-type (quote (unsigned-byte 8))
                             :adjustable t :fill-pointer 0)))
      (grpc-kit/protobuf::write-scalar :int32 -1 output)
      (cl-weave:expect (= (length output) 10) :to-be-truthy)
      (cl-weave:expect (= (grpc-kit/protobuf::read-scalar :int32 output 0 (length output)) -1)
                       :to-be-truthy)))
  (cl-weave:it-fuzz "signed varints round-trip"
      ((value (cl-weave:gen-integer :min -2147483648 :max 2147483647)))
      (:trials 500)
    (let ((output (make-array 0 :element-type (quote (unsigned-byte 8))
                             :adjustable t :fill-pointer 0)))
      (grpc-kit/protobuf::write-scalar :sint32 value output)
      (cl-weave:expect (= (grpc-kit/protobuf::read-scalar :sint32 output 0 (length output)) value)
                       :to-be-truthy)))
  (cl-weave:it "rejects invalid UTF-8"
    (cl-weave:expect
     (handler-case (progn (grpc-kit/protobuf::read-scalar :string (make-array 2 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (1 255))) 0 2) nil)
       (grpc-kit/protobuf::protobuf-decode-error () t))
     :to-be-truthy)))
