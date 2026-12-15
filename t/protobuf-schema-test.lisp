(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message schema-example
  (schema-count 1 :int32)
  (schema-items 2 :uint32 :rule :repeated))

(cl-weave:describe "protobuf schema"
  (cl-weave:it "creates a class with named accessors"
    (let ((value (make-instance (quote schema-example) :schema-count 7)))
      (cl-weave:expect (= (schema-count value) 7) :to-be-truthy)))
  (cl-weave:it "rejects reserved and duplicate field numbers"
    (dolist (fields (quote (((a 19000 :int32)) ((a 1 :int32) (b 1 :bool)))))
      (cl-weave:expect
       (handler-case (progn (grpc-kit/protobuf::validate-fields fields) nil)
         (error () t))
       :to-be-truthy))))
