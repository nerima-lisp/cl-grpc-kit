(in-package #:grpc-kit/test)

(progn (cl-weave:describe "gRPC compression"
  (cl-weave:it "enforces decompressed size limits"
    (let* ((input (make-array 8192 :element-type (quote (unsigned-byte 8)) :initial-element 0))
           (compressed (grpc-kit::compress-message input "gzip")))
      (cl-weave:expect
       (handler-case (progn (grpc-kit::decompress-message compressed t "gzip" :max-size 4096) nil)
         (grpc-kit::grpc-status-error (condition)
           (eq (grpc-kit::grpc-status-code condition) :resource-exhausted)))
       :to-be-truthy)))
  (cl-weave:it "rejects compressed messages without an encoding"
    (cl-weave:expect
     (handler-case (progn (grpc-kit::decompress-message (make-array 0 :element-type (quote (unsigned-byte 8))) t nil) nil)
       (grpc-kit::grpc-status-error (condition) (eq (grpc-kit::grpc-status-code condition) :internal)))
     :to-be-truthy))
  (cl-weave:it-fuzz "gzip round-trips octets"
      ((bytes (cl-weave:gen-vector (cl-weave:gen-integer :min 0 :max 255) :max-length 128)))
      (:trials 100)
    (let* ((octets (coerce bytes (quote (vector (unsigned-byte 8)))))
           (compressed (grpc-kit::compress-message octets "gzip")))
      (cl-weave:expect (equalp octets (grpc-kit::decompress-message compressed t "gzip")) :to-be-truthy)))) (cl-weave:describe "compression errors" (cl-weave:it "maps unsupported and malformed encodings" (dolist (pair (quote (("br" . :unimplemented) ("identity" . :internal) ("gzip" . :internal)))) (cl-weave:expect (handler-case (progn (grpc-kit:decompress-message (make-array 1 :element-type (quote (unsigned-byte 8)) :initial-element 0) t (car pair)) nil) (grpc-kit:grpc-status-error (condition) (eq (grpc-kit:grpc-status-code condition) (cdr pair)))) :to-be-truthy)))))
