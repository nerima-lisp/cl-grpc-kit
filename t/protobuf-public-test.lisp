(in-package #:grpc-kit/test)

(grpc-kit/protobuf:define-message public-person
  (public-name 1 :string)
  (public-age 2 :int32))

(cl-weave:describe "protobuf public API"
  (cl-weave:it "defines and round-trips a message"
    (let* ((person (make-instance (quote public-person) :public-name "Ada" :public-age 37))
           (octets (grpc-kit/protobuf:encode-message person))
           (copy (grpc-kit/protobuf:decode-message (quote public-person) octets)))
      (cl-weave:expect (string= (public-name copy) "Ada") :to-be-truthy)
      (cl-weave:expect (= (public-age copy) 37) :to-be-truthy))))
