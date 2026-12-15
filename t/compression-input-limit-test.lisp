(in-package #:grpc-kit/test)

(cl-weave:describe "compressed input limit"
  (cl-weave:it "rejects an oversized compressed input before decoding"
    (let ((input (make-array 5 :element-type (quote (unsigned-byte 8)) :initial-element 0)))
      (cl-weave:expect
       (handler-case (progn (grpc-kit::decompress-message input t "gzip" :max-size 4) nil)
         (grpc-kit::grpc-status-error (condition)
           (eq (grpc-kit::grpc-status-code condition) :resource-exhausted)))
       :to-be-truthy))))
