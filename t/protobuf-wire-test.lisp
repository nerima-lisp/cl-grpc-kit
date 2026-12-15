(in-package #:grpc-kit/test)

(cl-weave:describe "protobuf wire primitives"
  (cl-weave:it-fuzz "varints round-trip"
      ((number (cl-weave:gen-integer :min 0 :max 18446744073709551615)))
      (:trials 500)
    (let ((output (make-array 0 :element-type (quote (unsigned-byte 8))
                             :adjustable t :fill-pointer 0)))
      (grpc-kit/protobuf::write-varint number output)
      (multiple-value-bind (decoded end)
          (grpc-kit/protobuf::read-varint output 0 (length output))
        (cl-weave:expect (= decoded number) :to-be-truthy)
        (cl-weave:expect (= end (length output)) :to-be-truthy))))
  (cl-weave:it "rejects truncated and overflowing varints"
    (dolist (input (list (vector 128)
                         (vector 128 128 128 128 128 128 128 128 128 2)))
      (cl-weave:expect
       (handler-case (progn (grpc-kit/protobuf::read-varint input 0 (length input)) nil)
         (grpc-kit/protobuf::protobuf-decode-error () t))
       :to-be-truthy)))
  (cl-weave:it "rejects invalid tags and truncated lengths"
    (dolist (input (list (vector 0) (vector 11) (vector 14)))
      (cl-weave:expect
       (handler-case (progn (grpc-kit/protobuf::read-tag input 0 (length input)) nil)
         (grpc-kit/protobuf::protobuf-decode-error () t))
       :to-be-truthy))
    (cl-weave:expect
     (handler-case (progn (grpc-kit/protobuf::read-length (vector 2 1) 0 2) nil)
       (grpc-kit/protobuf::protobuf-decode-error () t))
     :to-be-truthy)))
