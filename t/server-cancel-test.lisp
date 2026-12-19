(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC in-flight cancellation"
  (cl-weave:it "wakes a blocked request reader when shutdown cancels it"
    (let* ((server (grpc-kit:make-grpc-server))
           (entered (sb-thread:make-semaphore :count 0))
           (wakeup (sb-thread:make-semaphore :count 0))
           (reset-count 0) (error-result nil) (context nil)
           (adapter (grpc-kit::make-grpc-adapter
                     :headers (lambda (status headers) (declare (ignore status headers)))
                     :trailers-only (lambda (status headers) (declare (ignore status headers)))
                     :trailers (lambda (headers) (declare (ignore headers)))
                     :read (lambda () (sb-thread:signal-semaphore entered)
                             (sb-thread:wait-on-semaphore wakeup) :end)
                     :write (lambda (bytes) (declare (ignore bytes)))
                     :reset (lambda () (incf reset-count) (sb-thread:signal-semaphore wakeup))
                     :cancelled (lambda () nil) :peer (lambda () nil))))
      (grpc-kit:register-service server sample-service (sample-handler-table))
      (let ((worker (sb-thread:make-thread
                     (lambda ()
                       (handler-case
                           (grpc-kit::serve-grpc-call
                            server "/helloworld.Greeter/Unary"
                            (list (http-kit:make-http-header "content-type" "application/grpc")) adapter)
                         (error (condition) (setf error-result condition)))))))
        (sb-thread:wait-on-semaphore entered)
        (sb-thread:with-mutex ((grpc-kit::grpc-server-lock server))
          (maphash (lambda (call value) (declare (ignore value)) (setf context call))
                   (grpc-kit::grpc-server-active server)))
        (grpc-kit:stop-grpc-server server :graceful-timeout 0)
        (sb-thread:join-thread worker)
        (cl-weave:expect (null error-result) :to-be-truthy)
        (cl-weave:expect (= reset-count 1) :to-be-truthy)
        (cl-weave:expect (grpc-kit:grpc-call-cancelled-p context) :to-be-truthy)
        (cl-weave:expect (zerop (hash-table-count (grpc-kit::grpc-server-active server))) :to-be-truthy)))))
