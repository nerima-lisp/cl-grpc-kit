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
      (cl-weave:expect (= (merge-b child) 9) :to-be-truthy)))) (grpc-kit/protobuf:define-message merge-list-child (merge-items 1 :int32 :rule :repeated)) (grpc-kit/protobuf:define-message merge-list-parent (merge-list-value 1 (:message merge-list-child))) (cl-weave:describe "large protobuf merges" (cl-weave:it "merges repeated and unknown values within ten seconds" (dolist (tag (quote (8 24))) (let ((wire (make-array 400000 :element-type (quote (unsigned-byte 8))))) (dotimes (i 100000) (replace wire (vector 10 2 tag 1) :start1 (* 4 i))) (let* ((start (get-internal-real-time)) (message (sb-ext:with-timeout 10 (grpc-kit/protobuf:decode-message (quote merge-list-parent) wire))) (child (merge-list-value message))) (cl-weave:expect (< (- (get-internal-real-time) start) (* 10 internal-time-units-per-second)) :to-be-truthy) (cl-weave:expect (= (if (= tag 8) (length (merge-items child)) (length (grpc-kit/protobuf::message-unknown-fields child))) 100000) :to-be-truthy))))) (cl-weave:it-fuzz "merges arbitrary repeated child occurrences" ((items (cl-weave:gen-list (cl-weave:gen-integer :min 0 :max 127) :max-length 30))) (:trials 300) (let* ((wire (make-array (* 4 (length items)) :element-type (quote (unsigned-byte 8)))) (position 0)) (dolist (item items) (replace wire (vector 10 2 8 item) :start1 position) (incf position 4)) (when items (cl-weave:expect (equal items (merge-items (merge-list-value (grpc-kit/protobuf:decode-message (quote merge-list-parent) wire)))) :to-be-truthy)))))
