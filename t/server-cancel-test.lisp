(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC in-flight cancellation"
  (cl-weave:it "wakes a blocked request reader when shutdown cancels it"
    (let* ((server (grpc-kit:make-grpc-server))
           (entered (sb-thread:make-semaphore :count 0))
           (wakeup (sb-thread:make-semaphore :count 0))
           (reset-count 0) (error-result nil) (context nil)
           (adapter (grpc-kit::make-grpc-adapter
                     :headers (lambda (status headers) (declare (ignore status headers)))
                     :trailers-only (lambda (status headers) (declare (ignore status)) (assert (equal "1" (cdr (assoc "grpc-status" headers :test #'string=)))))
                     :trailers (lambda (headers) (declare (ignore headers)))
                     :read (lambda () (sb-thread:signal-semaphore entered)
                             (sb-thread:wait-on-semaphore wakeup) :end)
                     :write (lambda (bytes) (declare (ignore bytes)))
                     :wake-reader (lambda () (incf reset-count) (sb-thread:signal-semaphore wakeup))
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
        (cl-weave:expect (zerop (hash-table-count (grpc-kit::grpc-server-active server))) :to-be-truthy))))
  (cl-weave:it "delivers deadline status and cancellation to a running handler"
    (let* ((server (grpc-kit:make-grpc-server))
           (entered (sb-thread:make-semaphore :count 0))
           (wake (sb-thread:make-semaphore :count 0))
           (context nil) (observed nil) (status nil) (events nil) (failure nil)
           (adapter (grpc-kit::make-grpc-adapter
                     :headers (lambda (code fields) (declare (ignore code fields)))
                     :trailers (lambda (fields) (push :trailers events)
                                 (setf status (cdr (assoc "grpc-status" fields :test #'string=))))
                     :read (lambda () (sb-thread:signal-semaphore entered)
                             (sb-thread:wait-on-semaphore wake) :end)
                     :write (lambda (bytes) (declare (ignore bytes)))
                     :wake-reader (lambda () (push :wake events) (sb-thread:signal-semaphore wake))
                     :cancelled (lambda () nil) :peer (lambda () nil)))
           (handlers (sample-handler-table)))
      (setf (cdr (assoc "Bidi" handlers :test #'string=))
            (lambda (call read send)
              (declare (ignore send))
              (setf context call)
              (handler-case (funcall read) (grpc-kit:grpc-status-error () nil))
              (setf observed (grpc-kit:grpc-call-cancelled-p call))))
      (grpc-kit:register-service server sample-service handlers)
      (let ((worker (sb-thread:make-thread
                     (lambda ()
                       (handler-case
                           (grpc-kit::serve-grpc-call
                            server "/helloworld.Greeter/Bidi"
                            (list (http-kit:make-http-header "content-type" "application/grpc")) adapter)
                         (error (condition) (setf failure condition)))))))
        (sb-thread:wait-on-semaphore entered)
        (setf (grpc-kit::grpc-context-headers-sent-p context) t
              (grpc-kit::grpc-context-deadline context) 0)
        (sb-thread:join-thread (grpc-kit::watch-deadline context))
        (sb-thread:join-thread worker)
        (cl-weave:expect (equal status "4") :to-be-truthy)
        (cl-weave:expect observed :to-be-truthy)
        (cl-weave:expect (equal (reverse events) (quote (:trailers :wake))) :to-be-truthy)
        (cl-weave:expect (null failure) :to-be-truthy)))))
