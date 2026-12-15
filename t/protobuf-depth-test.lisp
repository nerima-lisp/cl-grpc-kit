(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message depth-example
  (depth-child 1 (:message depth-example)))

(defun nested-message-octets (depth)
  (let ((wire (make-array 0 :element-type (quote (unsigned-byte 8)) :adjustable t :fill-pointer 0)))
    (dotimes (index depth wire)
      (let ((next (make-array 0 :element-type (quote (unsigned-byte 8)) :adjustable t :fill-pointer 0)))
        (grpc-kit/protobuf::write-varint 10 next)
        (grpc-kit/protobuf::write-varint (length wire) next)
        (loop for byte across wire do (vector-push-extend byte next))
        (setf wire next)))))

(cl-weave:describe "protobuf nesting limits"
  (cl-weave:it "rejects messages beyond the default depth"
    (cl-weave:expect
     (handler-case (progn (grpc-kit/protobuf::decode-message (quote depth-example) (nested-message-octets 101)) nil)
       (grpc-kit/protobuf::protobuf-decode-error () t))
     :to-be-truthy)))
