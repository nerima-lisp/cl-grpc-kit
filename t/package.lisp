(in-package #:cl-user)

(defpackage #:grpc-kit/test
  (:use #:cl)
  (:export #:run-tests))

(in-package #:grpc-kit/test)

(defun run-tests ()
  (unless (cl-weave:run-all :reporter :spec :timeout-ms 10000)
    (error "cl-grpc-kit test suite failed"))
  t)
