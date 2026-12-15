(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC framing boundaries"
  (cl-weave:it "reads one message across three chunks"
    (let* ((body (make-array 4 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (1 2 3 4))))
           (frame (grpc-kit::encode-frame body))
           (reader (grpc-kit::make-frame-reader))
           (result (append (grpc-kit::feed-frame-reader reader (subseq frame 0 2))
                           (grpc-kit::feed-frame-reader reader (subseq frame 2 7))
                           (grpc-kit::feed-frame-reader reader (subseq frame 7)))))
      (cl-weave:expect (= (length result) 1) :to-be-truthy)
      (cl-weave:expect (equalp (cdar result) body) :to-be-truthy)))
  (cl-weave:it "reads two messages from one chunk"
    (let* ((first (make-array 1 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (1))))
           (second (make-array 1 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (2))))
           (chunk (concatenate (quote (vector (unsigned-byte 8)))
                               (grpc-kit::encode-frame first) (grpc-kit::encode-frame second)))
           (result (grpc-kit::feed-frame-reader (grpc-kit::make-frame-reader) chunk)))
      (cl-weave:expect (= (length result) 2) :to-be-truthy)
      (cl-weave:expect (equalp (cdar result) first) :to-be-truthy)
      (cl-weave:expect (equalp (cdr (second result)) second) :to-be-truthy))))
