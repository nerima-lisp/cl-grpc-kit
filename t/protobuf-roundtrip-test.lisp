(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message property-child
  (property-inner 1 :sint64))
(grpc-kit/protobuf::define-message property-message
  (property-number 1 :int32)
  (property-text 2 :string)
  (property-child-value 3 (:message property-child))
  (property-items 4 :sint32 :rule :repeated)
  (property-map 5 (:map :string :int32) :rule :map))

(cl-weave:describe "protobuf message properties"
  (cl-weave:it-fuzz "round-trips nested messages, repeated values, and maps"
      ((number (cl-weave:gen-integer :min -1000000 :max 1000000))
       (text (cl-weave:gen-string :alphabet "abcλ日" :max-length 32))
       (items (cl-weave:gen-list (cl-weave:gen-integer :min -100 :max 100) :max-length 16)))
      (:trials 500)
    (let* ((message (make-instance (quote property-message) :property-number number :property-text text
                                   :property-child-value (make-instance (quote property-child) :property-inner number)
                                   :property-items items)))
      (setf (gethash text (property-map message)) number)
      (let* ((wire (grpc-kit/protobuf::encode-message message))
             (decoded (grpc-kit/protobuf::decode-message (quote property-message) wire)))
        (cl-weave:expect (= (property-number decoded) number) :to-be-truthy)
        (cl-weave:expect (string= (property-text decoded) text) :to-be-truthy)
        (cl-weave:expect (= (property-inner (property-child-value decoded)) number) :to-be-truthy)
        (cl-weave:expect (equal (property-items decoded) items) :to-be-truthy)
        (cl-weave:expect (= (gethash text (property-map decoded)) number) :to-be-truthy)))))
