(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC server shutdown"
  (cl-weave:it "cancels active calls and resets their streams"
    (let* ((server (grpc-kit:make-grpc-server)) (resets 0)
           (adapter (grpc-kit::make-grpc-adapter :reset (lambda () (incf resets))
                      :cancelled (lambda () nil)))
           (context (grpc-kit::%make-grpc-context :adapter adapter)))
      (setf (gethash context (grpc-kit::grpc-server-active server)) t)
      (grpc-kit:stop-grpc-server server :graceful-timeout 0)
      (cl-weave:expect (grpc-kit:grpc-call-cancelled-p context) :to-be-truthy)
      (cl-weave:expect (= resets 1) :to-be-truthy)
      (grpc-kit:stop-grpc-server server :graceful-timeout 0)
      (cl-weave:expect (= resets 1) :to-be-truthy))))
