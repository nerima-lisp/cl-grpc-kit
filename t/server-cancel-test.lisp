(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC short server deadlines"
  (cl-weave:it "expires repeated short deadlines without losing the context lock"
    (dotimes (index 500)
      (declare (ignorable index))
      (let* ((adapter (grpc-kit::make-grpc-adapter
                       :trailers-only (lambda (status headers) (declare (ignore status headers)))
                       :wake-reader (lambda () nil)))
             (context (grpc-kit::%make-grpc-context
                       :adapter adapter :deadline (+ (grpc-kit::monotonic-seconds) 1/1000)))
             (watcher (grpc-kit::watch-deadline context)))
        (sb-thread:join-thread watcher)
        (cl-weave:expect (grpc-kit:grpc-call-cancelled-p context) :to-be-truthy)))))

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
        (cl-weave:expect (null failure) :to-be-truthy))))
  (cl-weave:it "rejects data while deadline trailers are being sent"
    (let* ((entered (sb-thread:make-semaphore :count 0))
           (release (sb-thread:make-semaphore :count 0))
           (events nil) (result nil)
           (adapter (grpc-kit::make-grpc-adapter
                     :trailers (lambda (fields)
                                 (push (cdr (assoc "grpc-status" fields :test #'string=)) events)
                                 (sb-thread:signal-semaphore entered)
                                 (sb-thread:wait-on-semaphore release))
                     :write (lambda (bytes) (declare (ignore bytes)) (push :data events))
                     :wake-reader (lambda () nil)
                     :cancelled (lambda () nil)))
           (context (grpc-kit::%make-grpc-context :adapter adapter
                     :response-type 'rpc-sample :headers-sent-p t))
           (worker (sb-thread:make-thread
                    (lambda () (grpc-kit::cancel-call context :deadline-exceeded)))))
      (sb-thread:wait-on-semaphore entered)
      (unwind-protect
           (setf result
                 (handler-case
                     (progn (grpc-kit:grpc-call-write context (make-instance 'rpc-sample)) :sent)
                   (grpc-kit:grpc-status-error (condition) (grpc-kit:grpc-status-code condition))))
        (sb-thread:signal-semaphore release)
        (sb-thread:join-thread worker))
      (cl-weave:expect (eq result :cancelled) :to-be-truthy)
      (cl-weave:expect (equal events '("4")) :to-be-truthy)))
  (cl-weave:it "finishes an in-flight data write before deadline trailers"
    (let* ((entered (sb-thread:make-semaphore :count 0))
           (release (sb-thread:make-semaphore :count 0))
           (events nil) (lock-was-free nil)
           (adapter (grpc-kit::make-grpc-adapter
                     :trailers (lambda (fields) (declare (ignore fields)) (push :trailers events))
                     :write (lambda (bytes)
                              (declare (ignore bytes))
                              (push :write-start events)
                              (sb-thread:signal-semaphore entered)
                              (sb-thread:wait-on-semaphore release)
                              (push :write-end events))
                     :wake-reader (lambda () nil) :cancelled (lambda () nil)))
           (context (grpc-kit::%make-grpc-context :adapter adapter
                     :response-type 'rpc-sample :headers-sent-p t))
           (writer (sb-thread:make-thread
                    (lambda () (grpc-kit:grpc-call-write context (make-instance 'rpc-sample)))))
           (finisher nil))
      (sb-thread:wait-on-semaphore entered)
      (setf lock-was-free (sb-thread:grab-mutex (grpc-kit::grpc-context-lock context) :waitp nil))
      (when lock-was-free (sb-thread:release-mutex (grpc-kit::grpc-context-lock context)))
      (setf finisher (sb-thread:make-thread
                      (lambda () (grpc-kit::cancel-call context :deadline-exceeded))))
      (sb-thread:signal-semaphore release)
      (sb-thread:join-thread writer)
      (sb-thread:join-thread finisher)
      (cl-weave:expect (null lock-was-free) :to-be-truthy)
      (cl-weave:expect (equal (reverse events) '(:write-start :write-end :trailers)) :to-be-truthy)))
  (cl-weave:it "tolerates a peer reset while sending deadline status"
    (dolist (headers-sent-p (quote (nil t)))
      (let* ((wakes 0)
             (reset (make-condition (quote http-kit:http-protocol-error)
                                    :message "peer reset" :operation :http2-server :http2-error-code 8))
             (adapter (grpc-kit::make-grpc-adapter
                       :trailers-only (lambda (status headers)
                                        (declare (ignore status headers))
                                        (error reset))
                       :trailers (lambda (headers) (declare (ignore headers)) (error reset))
                       :cancelled (lambda () (values t reset))
                       :wake-reader (lambda () (incf wakes))))
             (context (grpc-kit::%make-grpc-context :adapter adapter
                       :headers-sent-p headers-sent-p)))
        (cl-weave:expect (eq :completed
                             (handler-case
                                 (progn (grpc-kit::cancel-call context :deadline-exceeded) :completed)
                               (error () :error)))
                         :to-be-truthy)
        (cl-weave:expect (= wakes 1) :to-be-truthy)
        (cl-weave:expect (grpc-kit:grpc-call-cancelled-p context) :to-be-truthy))))
  (cl-weave:it "propagates a deadline write error without peer cancellation"
    (let* ((adapter (grpc-kit::make-grpc-adapter
                     :trailers-only (lambda (status headers)
                                      (declare (ignore status headers))
                                      (error (quote http-kit:http-protocol-error) :message "transport failure" :operation :http2-server :http2-error-code 8))
                     :cancelled (lambda () nil) :wake-reader (lambda () nil)))
           (context (grpc-kit::%make-grpc-context :adapter adapter)))
      (cl-weave:expect (handler-case (progn (grpc-kit::cancel-call context :deadline-exceeded) nil)
                         (error () t))
                       :to-be-truthy)))
  (cl-weave:it "propagates an unrelated protocol error after peer cancellation"
    (let* ((reset (make-condition (quote http-kit:http-protocol-error)
                                  :message "reset" :operation :http2-server :http2-error-code 8))
           (other (make-condition (quote http-kit:http-protocol-error)
                                  :message "other" :operation :http2-server :http2-error-code 1))
           (adapter (grpc-kit::make-grpc-adapter
                     :trailers-only (lambda (status headers)
                                      (declare (ignore status headers)) (error other))
                     :cancelled (lambda () (values t reset))
                     :wake-reader (lambda () nil)))
           (context (grpc-kit::%make-grpc-context :adapter adapter)))
      (cl-weave:expect (handler-case (progn (grpc-kit::cancel-call context :deadline-exceeded) nil)
                         (http-kit:http-protocol-error (condition) (eq condition other)))
                       :to-be-truthy))))
