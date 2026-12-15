(in-package #:grpc-kit/test)

(progn (cl-weave:describe "gRPC framing"
  (cl-weave:it "rejects an oversized prefix before accepting a body"
    (let ((reader (grpc-kit::make-frame-reader :max-size 4))
          (prefix (make-array 5 :element-type (quote (unsigned-byte 8)) :initial-contents (quote (0 0 0 0 5)))))
      (cl-weave:expect
       (handler-case (progn (grpc-kit::feed-frame-reader reader prefix) nil)
         (grpc-kit::grpc-status-error (condition)
           (eq (grpc-kit::grpc-status-code condition) :resource-exhausted)))
       :to-be-truthy)
      (cl-weave:expect (null (grpc-kit::frame-reader-body reader)) :to-be-truthy)))
  (cl-weave:it-fuzz "reassembles an arbitrary split frame"
      ((bytes (cl-weave:gen-vector (cl-weave:gen-integer :min 0 :max 255) :max-length 100))
       (split (cl-weave:gen-integer :min 0 :max 105)))
      (:trials 500)
    (let* ((octets (coerce bytes (quote (vector (unsigned-byte 8)))))
           (frame (grpc-kit::encode-frame octets))
           (position (min split (length frame)))
           (reader (grpc-kit::make-frame-reader))
           (messages (append (grpc-kit::feed-frame-reader reader (subseq frame 0 position))
                             (grpc-kit::feed-frame-reader reader (subseq frame position)))))
      (cl-weave:expect (= (length messages) 1) :to-be-truthy)
      (cl-weave:expect (equalp (cdar messages) octets) :to-be-truthy)))) (cl-weave:describe "framing chunk properties" (cl-weave:it-fuzz "reassembles three chunks and two messages in one chunk" ((left (cl-weave:gen-vector (cl-weave:gen-integer :min 0 :max 255) :max-length 50)) (right (cl-weave:gen-vector (cl-weave:gen-integer :min 0 :max 255) :max-length 50)) (a (cl-weave:gen-integer :min 0 :max 55)) (b (cl-weave:gen-integer :min 0 :max 55))) (:trials 500) (let* ((one (coerce left (quote (vector (unsigned-byte 8))))) (two (coerce right (quote (vector (unsigned-byte 8))))) (first (grpc-kit:encode-frame one)) (second (grpc-kit:encode-frame two)) (i (min a b (length first))) (j (min (max a b) (length first))) (reader (grpc-kit:make-frame-reader)) (messages (append (grpc-kit:feed-frame-reader reader (subseq first 0 i)) (grpc-kit:feed-frame-reader reader (subseq first i j)) (grpc-kit:feed-frame-reader reader (concatenate (quote (vector (unsigned-byte 8))) (subseq first j) second)))) (combined (grpc-kit:feed-frame-reader (grpc-kit:make-frame-reader) (concatenate (quote (vector (unsigned-byte 8))) first second)))) (cl-weave:expect (= (length messages) 2) :to-be-truthy) (cl-weave:expect (equalp (mapcar (function cdr) messages) (list one two)) :to-be-truthy) (cl-weave:expect (equalp combined messages) :to-be-truthy)))))
