(in-package #:grpc-kit/test)

(defun adapter-test-handlers (bidi)
  (let ((handlers (sample-handler-table)))
    (setf (cdr (assoc "Bidi" handlers :test #'string=)) bidi)
    handlers))

(defun adapter-test-call (channel path)
  (grpc-kit:open-client-call channel :path path :kind :bidi-streaming
                             :request-type 'rpc-sample :response-type 'rpc-sample))

(defun adapter-test-server-deadline-call (channel)
  (let* ((path "/helloworld.Greeter/Bidi")
         (stream (grpc-kit::%client-open
                  (grpc-kit::client-channel-connection channel)
                  (grpc-kit::client-channel-uri channel) path
                  '(("te" . "trailers") ("content-type" . "application/grpc")
                    ("grpc-timeout" . "500m")))))
    (grpc-kit::%make-client-call :stream stream :path path :kind :bidi-streaming
                                 :request-type 'rpc-sample :response-type 'rpc-sample
                                 :compression "identity")))

(defun adapter-test-status (call)
  (handler-case (progn (grpc-kit:client-call-receive call) :ok)
    (grpc-kit:grpc-status-error (condition) (grpc-kit:grpc-status-code condition))))

(cl-weave:describe "gRPC HTTP adapter integration"
  (cl-weave:it "returns UNIMPLEMENTED from trailers-only headers"
    (let ((server (grpc-kit:make-grpc-server)) (channel nil))
      (unwind-protect
           (let ((port (grpc-kit:start-grpc-server server)))
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" port)))
             (let ((call (adapter-test-call channel "/helloworld.Greeter/Missing")))
               (cl-weave:expect (eq :unimplemented (adapter-test-status call)) :to-be-truthy)))
        (when channel (grpc-kit:close-client-channel channel))
        (grpc-kit:stop-grpc-server server :graceful-timeout 1))))
  (cl-weave:it "exposes peer cancellation and address to the handler"
    (let ((server (grpc-kit:make-grpc-server)) (channel nil)
          (entered (sb-thread:make-semaphore)) (observed (sb-thread:make-semaphore))
          (peer nil) (cancelled nil))
      (grpc-kit:register-service
       server sample-service
       (adapter-test-handlers
        (lambda (context read write)
          (declare (ignore read write))
          (setf peer (grpc-kit:grpc-context-peer context))
          (sb-thread:signal-semaphore entered)
          (loop repeat 400
                when (grpc-kit:grpc-call-cancelled-p context)
                  do (setf cancelled t) (return)
                do (sb-thread:wait-on-semaphore observed :timeout 0.01))
          (sb-thread:signal-semaphore observed))))
      (unwind-protect
           (let ((port (grpc-kit:start-grpc-server server)))
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" port)))
             (let ((call (adapter-test-call channel "/helloworld.Greeter/Bidi")))
               (cl-weave:expect (sb-thread:wait-on-semaphore entered :timeout 3) :to-be-truthy)
               (grpc-kit:cancel-client-call call)
               (cl-weave:expect (sb-thread:wait-on-semaphore observed :timeout 5) :to-be-truthy)
               (cl-weave:expect cancelled :to-be-truthy)
               (cl-weave:expect (equal peer "127.0.0.1") :to-be-truthy)))
        (when channel (grpc-kit:close-client-channel channel))
        (grpc-kit:stop-grpc-server server :graceful-timeout 1))))
  (cl-weave:it "ends a deadline response and wakes a blocked reader"
    (let ((server (grpc-kit:make-grpc-server)) (channel nil)
          (entered (sb-thread:make-semaphore)) (woken (sb-thread:make-semaphore)))
      (grpc-kit:register-service
       server sample-service
       (adapter-test-handlers
        (lambda (context read write)
          (declare (ignore context write))
          (sb-thread:signal-semaphore entered)
          (unwind-protect (funcall read) (sb-thread:signal-semaphore woken)))))
      (unwind-protect
           (let ((port (grpc-kit:start-grpc-server server)))
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" port)))
             (let ((call (adapter-test-server-deadline-call channel)))
               (cl-weave:expect (sb-thread:wait-on-semaphore entered :timeout 3) :to-be-truthy)
               (cl-weave:expect (eq :deadline-exceeded (adapter-test-status call)) :to-be-truthy)
               (cl-weave:expect (sb-thread:wait-on-semaphore woken :timeout 3) :to-be-truthy)))
        (when channel (grpc-kit:close-client-channel channel))
        (grpc-kit:stop-grpc-server server :graceful-timeout 1))))
  (cl-weave:it "drains an active call while stopping the listener"
    (let ((server (grpc-kit:make-grpc-server)) (channel nil) (stopper nil)
          (entered (sb-thread:make-semaphore)) (release (sb-thread:make-semaphore)))
      (grpc-kit:register-service
       server sample-service
       (adapter-test-handlers
        (lambda (context read write)
          (declare (ignore context read))
          (sb-thread:signal-semaphore entered)
          (when (sb-thread:wait-on-semaphore release :timeout 5)
            (funcall write (make-instance 'rpc-sample :rpc-value 42))))))
      (unwind-protect
           (let ((port (grpc-kit:start-grpc-server server)))
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" port)))
             (let ((call (adapter-test-call channel "/helloworld.Greeter/Bidi")))
               (grpc-kit:client-call-end call)
               (cl-weave:expect (sb-thread:wait-on-semaphore entered :timeout 3) :to-be-truthy)
               (setf stopper (sb-thread:make-thread
                              (lambda () (grpc-kit:stop-grpc-server server :graceful-timeout 5))))
               (loop repeat 300
                     until (sb-thread:with-mutex ((grpc-kit::grpc-server-lock server))
                             (grpc-kit::grpc-server-stopping-p server))
                     do (sb-thread:wait-on-semaphore release :timeout 0.01))
               (sb-thread:signal-semaphore release)
               (cl-weave:expect (= 42 (rpc-value (grpc-kit:client-call-receive call))) :to-be-truthy)
               (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy)
               (sb-thread:join-thread stopper)
               (setf stopper nil)))
        (sb-thread:signal-semaphore release)
        (when stopper (sb-thread:join-thread stopper))
        (when channel (grpc-kit:close-client-channel channel))
        (grpc-kit:stop-grpc-server server :graceful-timeout 1)))))

(cl-weave:describe "Deadline connection reuse"
  (cl-weave:it "keeps the channel usable after a server-stream deadline"
    (let* ((server (grpc-kit:make-grpc-server)) (channel nil)
           (handlers (sample-handler-table))
           (entered (sb-thread:make-semaphore))
           (cancelled (sb-thread:make-semaphore)))
      (setf (cdr (assoc "Server" handlers :test #'string=))
            (lambda (context request send)
              (funcall send request)
              (sb-thread:signal-semaphore entered)
              (loop repeat 500
                    when (grpc-kit:grpc-call-cancelled-p context)
                      do (sb-thread:signal-semaphore cancelled) (return)
                    do (sleep 0.01))))
      (grpc-kit:register-service server sample-service handlers)
      (unwind-protect
           (let ((port (grpc-kit:start-grpc-server server)))
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" port)))
             (let ((call (grpc-kit:open-client-call
                          channel :path "/helloworld.Greeter/Server" :kind :server-streaming
                          :request-type 'rpc-sample :response-type 'rpc-sample
                          :deadline (+ (get-internal-real-time) internal-time-units-per-second))))
               (grpc-kit:client-call-send call (make-instance 'rpc-sample :rpc-value 12))
               (grpc-kit:client-call-end call)
               (cl-weave:expect (sb-thread:wait-on-semaphore entered :timeout 3) :to-be-truthy)
               (cl-weave:expect (= 12 (rpc-value (grpc-kit:client-call-receive call))) :to-be-truthy)
               (cl-weave:expect (eq :deadline-exceeded (adapter-test-status call)) :to-be-truthy)
               (cl-weave:expect (sb-thread:wait-on-semaphore cancelled :timeout 3) :to-be-truthy))
             (let ((call (grpc-kit:open-client-call
                          channel :path "/helloworld.Greeter/Unary" :kind :unary
                          :request-type 'rpc-sample :response-type 'rpc-sample)))
               (grpc-kit:client-call-send call (make-instance 'rpc-sample :rpc-value 42))
               (grpc-kit:client-call-end call)
               (cl-weave:expect (= 42 (rpc-value (grpc-kit:client-call-receive call))) :to-be-truthy)
               (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy)))
        (when channel (grpc-kit:close-client-channel channel))
        (grpc-kit:stop-grpc-server server :graceful-timeout 1)))))
