(in-package #:grpc-kit/test)

(cl-weave:describe "protobuf 64-bit scalar properties"
  (cl-weave:it-fuzz "round-trips the full signed range"
      ((value (cl-weave:gen-integer :min -9223372036854775808 :max 9223372036854775807)))
      (:trials 500)
    (dolist (type (quote (:int64 :sint64 :sfixed64)))
      (let ((output (make-array 0 :element-type (quote (unsigned-byte 8)) :adjustable t :fill-pointer 0)))
        (grpc-kit/protobuf::write-scalar type value output)
        (cl-weave:expect (= value (grpc-kit/protobuf::read-scalar type output 0 (length output)))
                         :to-be-truthy))))
  (cl-weave:it-fuzz "round-trips the full unsigned range"
      ((value (cl-weave:gen-integer :min 0 :max 18446744073709551615)))
      (:trials 500)
    (dolist (type (quote (:uint64 :fixed64)))
      (let ((output (make-array 0 :element-type (quote (unsigned-byte 8)) :adjustable t :fill-pointer 0)))
        (grpc-kit/protobuf::write-scalar type value output)
        (cl-weave:expect (= value (grpc-kit/protobuf::read-scalar type output 0 (length output)))
                         :to-be-truthy)))))
