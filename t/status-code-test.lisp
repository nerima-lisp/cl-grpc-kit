(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC status codes"
  (cl-weave:it "round-trips all 17 status names and numbers"
    (loop for name in (quote (:ok :cancelled :unknown :invalid-argument :deadline-exceeded
                              :not-found :already-exists :permission-denied :resource-exhausted
                              :failed-precondition :aborted :out-of-range :unimplemented :internal
                              :unavailable :data-loss :unauthenticated))
          for number from 0
          do (cl-weave:expect (= (grpc-kit::status-number name) number) :to-be-truthy)
             (cl-weave:expect (eq (grpc-kit::status-name number) name) :to-be-truthy))))
