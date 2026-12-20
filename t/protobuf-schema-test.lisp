(in-package #:grpc-kit/test)

(grpc-kit/protobuf::define-message schema-example
  (schema-count 1 :int32)
  (schema-items 2 :uint32 :rule :repeated))

(cl-weave:describe "protobuf schema"
  (cl-weave:it "creates a class with named accessors"
    (let ((value (make-instance (quote schema-example) :schema-count 7)))
      (cl-weave:expect (= (schema-count value) 7) :to-be-truthy)))
  (cl-weave:it "accepts field numbers at valid boundaries"
    (dolist (number (quote (1 18999 20000 536870911)))
      (cl-weave:expect
       (macroexpand-1 `(grpc-kit/protobuf:define-message boundary (a ,number :int32)))
       :to-be-truthy)))
  (cl-weave:it "signals protobuf errors for invalid definitions"
    (dolist (form (quote ((grpc-kit/protobuf:define-message bad (a -1 :int32))
                         (grpc-kit/protobuf:define-message bad (a 0 :int32))
                         (grpc-kit/protobuf:define-message bad (a 19000 :int32))
                         (grpc-kit/protobuf:define-message bad (a 19999 :int32))
                         (grpc-kit/protobuf:define-message bad (a 536870912 :int32))
                         (grpc-kit/protobuf:define-message bad (a 1 :int32) (b 1 :bool))
                         (grpc-kit/protobuf:define-message bad (a 1 :int32) (a 2 :bool))
                         (grpc-kit/protobuf:define-enum bad))))
      (cl-weave:expect
       (handler-case (progn (macroexpand-1 form) nil)
         (grpc-kit/protobuf:protobuf-definition-error (condition)
           (and (typep condition (quote grpc-kit/protobuf:protobuf-error))
                (stringp (grpc-kit/protobuf:protobuf-definition-error-reason condition))))
         (error () nil))
       :to-be-truthy))))
