(in-package #:grpc-kit/protobuf)

(defclass protobuf-message ()
  ((unknown-fields :initform nil :accessor message-unknown-fields)))
