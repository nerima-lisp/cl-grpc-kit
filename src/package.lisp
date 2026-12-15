(in-package #:cl-user)

(defpackage #:grpc-kit
  (:use #:cl))

(defpackage #:grpc-kit/protobuf
  (:use #:cl)
  (:export #:define-message #:define-enum #:encode-message #:decode-message
           #:protobuf-error #:protobuf-decode-error #:protobuf-decode-error-reason #:+absent+))
