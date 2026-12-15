(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-enum signed-choice
  (choice-zero 0)
  (choice-negative -1))
(grpc-kit/protobuf::define-message enum-example
  (enum-value 1 :enum))

(cl-weave:describe "protobuf enums"
  (cl-weave:it "defines numeric constants and round-trips negative values"
    (let* ((message (make-instance (quote enum-example) :enum-value choice-negative))
           (wire (grpc-kit/protobuf::encode-message message))
           (decoded (grpc-kit/protobuf::decode-message (quote enum-example) wire)))
      (cl-weave:expect (= choice-zero 0) :to-be-truthy)
      (cl-weave:expect (= (enum-value decoded) -1) :to-be-truthy))))
