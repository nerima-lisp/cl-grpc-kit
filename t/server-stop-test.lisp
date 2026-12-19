(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC server shutdown"
  (cl-weave:it "cancels active calls and wakes their readers"
    (let* ((server (grpc-kit:make-grpc-server)) (resets 0) (events nil)
           (listener (grpc-kit::make-grpc-listener-adapter
                      :stop-accepting (lambda () (push :stop events))
                      :force-shutdown (lambda () (push :force events))))
           (adapter (grpc-kit::make-grpc-adapter :trailers-only (lambda (code fields) (declare (ignore code)) (push :trailers events) (assert (equal "1" (cdr (assoc "grpc-status" fields :test #'string=))))) :wake-reader (lambda () (push :wake events) (incf resets))
                      :cancelled (lambda () nil)))
           (context (grpc-kit::%make-grpc-context :adapter adapter)))
      (setf (gethash context (grpc-kit::grpc-server-active server)) t
            (grpc-kit::grpc-server-listener server) listener)
      (grpc-kit:stop-grpc-server server :graceful-timeout 0)
      (cl-weave:expect (grpc-kit:grpc-call-cancelled-p context) :to-be-truthy)
      (cl-weave:expect (= resets 1) :to-be-truthy)
      (cl-weave:expect (equal (reverse events) (quote (:stop :trailers :wake :force))) :to-be-truthy)
      (grpc-kit:stop-grpc-server server :graceful-timeout 0)
      (cl-weave:expect (= resets 1) :to-be-truthy)))
  (cl-weave:it "sends deadline trailers before the handler sees cancellation"
    (let* ((events nil) (seen nil) (context nil)
           (adapter (grpc-kit::make-grpc-adapter
                     :trailers (lambda (fields)
                                 (push (cdr (assoc "grpc-status" fields :test #'string=)) events))
                     :wake-reader (lambda ()
                                    (push (grpc-kit:grpc-call-cancelled-p context) events)
                                    (setf seen (grpc-kit:grpc-call-cancelled-p context)))
                     :cancelled (lambda () nil)))
           (call (grpc-kit::%make-grpc-context :adapter adapter :deadline 0 :headers-sent-p t)))
      (setf context call)
      (sb-thread:join-thread (grpc-kit::watch-deadline context))
      (cl-weave:expect (equal (reverse events) (quote ("4" t))) :to-be-truthy)
      (cl-weave:expect seen :to-be-truthy)))
  (cl-weave:it "rejects requests after stopping the listener"
    (let* ((events nil)
           (server (grpc-kit:make-grpc-server))
           (listener (grpc-kit::make-grpc-listener-adapter
                      :stop-accepting (lambda () (push :stop events))
                      :force-shutdown (lambda () (push :force events))))
           (adapter (grpc-kit::make-grpc-adapter))
           (rejected nil))
      (setf (grpc-kit::grpc-server-listener server) listener)
      (grpc-kit:stop-grpc-server server :graceful-timeout 0)
      (handler-case (grpc-kit::serve-grpc-call server "/missing" nil adapter)
        (grpc-kit:grpc-status-error () (setf rejected t)))
      (cl-weave:expect rejected :to-be-truthy)
      (cl-weave:expect (equal (reverse events) (quote (:stop :force))) :to-be-truthy)))
  (cl-weave:it "waits for a concurrent shutdown to finish"
               (let* ((server (grpc-kit:make-grpc-server))
                      (entered (sb-thread:make-semaphore))
                      (release (sb-thread:make-semaphore))
                      (started (sb-thread:make-semaphore))
                      (done (sb-thread:make-semaphore))
                      (first nil)
                      (second nil))
                 (setf (grpc-kit::grpc-server-listener server) (grpc-kit::make-grpc-listener-adapter
                                                                :stop-accepting
                                                                (lambda ())
                                                                :force-shutdown
                                                                (lambda ()
                                                                  (sb-thread:signal-semaphore
                                                                   entered)
                                                                  (sb-thread:wait-on-semaphore
                                                                   release
                                                                   :timeout
                                                                   3))))
                 (unwind-protect
                      (progn
                        (setf first (sb-thread:make-thread
                                     (lambda ()
                                       (grpc-kit:stop-grpc-server server
                                                                  :graceful-timeout
                                                                  1))))
                        (cl-weave:expect
                         (sb-thread:wait-on-semaphore entered :timeout 2)
                         :to-be-truthy)
                        (setf second (sb-thread:make-thread
                                      (lambda ()
                                        (sb-thread:signal-semaphore started)
                                        (grpc-kit:stop-grpc-server server
                                                                   :graceful-timeout
                                                                   1)
                                        (sb-thread:signal-semaphore done))))
                        (cl-weave:expect
                         (sb-thread:wait-on-semaphore started :timeout 2)
                         :to-be-truthy)
                        (cl-weave:expect
                         (not (sb-thread:wait-on-semaphore done :timeout 0.1))
                         :to-be-truthy)
                        (sb-thread:signal-semaphore release)
                        (cl-weave:expect
                         (sb-thread:wait-on-semaphore done :timeout 2)
                         :to-be-truthy))
                   (sb-thread:signal-semaphore release)
                   (when first
                     (sb-thread:join-thread first :timeout 3 :default nil))
                   (when second
                     (sb-thread:join-thread second :timeout 3 :default nil)))))
  (cl-weave:it "forces cleanup when listener shutdown fails"
               (let* ((server (grpc-kit:make-grpc-server))
                      (forced 0)
                      (errors 0)
                      (listener
                       (grpc-kit::make-grpc-listener-adapter :stop-accepting
                                                             (lambda ()
                                                               (error
                                                                "listener failure"))
                                                             :force-shutdown
                                                             (lambda ()
                                                               (incf forced)))))
                 (setf (grpc-kit::grpc-server-listener server) listener)
                 (loop repeat 2
                       do (handler-case (grpc-kit:stop-grpc-server server
                                                                   :graceful-timeout
                                                                   0)
                            (error ()
                              (incf errors))))
                 (cl-weave:expect (= forced 1) :to-be-truthy)
                 (cl-weave:expect (= errors 2) :to-be-truthy)))
  (cl-weave:it "cancels an active RPC after the graceful timeout"
    (let* ((server (grpc-kit:make-grpc-server))
           (handlers (sample-handler-table))
           (entered (sb-thread:make-semaphore))
           (release (sb-thread:make-semaphore))
           (stopped (sb-thread:make-semaphore))
           (received (sb-thread:make-semaphore))
           (before (sb-thread:list-all-threads))
           (handler-thread nil) (stopper nil) (receiver nil) (channel nil)
           (stop-error nil) (status nil) (elapsed nil))
      (setf (cdr (assoc "Bidi" handlers :test (function string=)))
            (lambda (context read write)
              (declare (ignore read write))
              (setf handler-thread sb-thread:*current-thread*)
              (sb-thread:signal-semaphore entered)
              (loop repeat 3000
                    until (or (grpc-kit:grpc-call-cancelled-p context)
                              (sb-thread:wait-on-semaphore release :timeout 0.01)))))
      (grpc-kit:register-service server sample-service handlers)
      (unwind-protect
           (let ((port (grpc-kit:start-grpc-server server)))
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" port)))
             (let ((call (grpc-kit:open-client-call channel :path "/helloworld.Greeter/Bidi"
                                                   :kind :bidi-streaming
                                                   :request-type (quote rpc-sample)
                                                   :response-type (quote rpc-sample))))
               (progn
                 (cl-weave:expect (sb-thread:wait-on-semaphore entered :timeout 3) :to-be-truthy)
                 (cl-weave:expect (and handler-thread (sb-thread:thread-alive-p handler-thread)) :to-be-truthy)
                 (cl-weave:expect
                  (sb-thread:with-mutex ((grpc-kit::grpc-server-lock server))
                    (= 1 (hash-table-count (grpc-kit::grpc-server-active server))))
                  :to-be-truthy))
               (setf receiver
                     (sb-thread:make-thread
                      (lambda ()
                        (setf status
                              (handler-case (progn (grpc-kit:client-call-receive call) :ok)
                                (grpc-kit:grpc-status-error (condition)
                                  (grpc-kit:grpc-status-code condition))))
                        (sb-thread:signal-semaphore received))))
               (setf stopper
                     (sb-thread:make-thread
                      (lambda ()
                        (let ((start (get-internal-real-time)))
                          (handler-case (grpc-kit:stop-grpc-server server :graceful-timeout 0.2)
                            (error (condition) (setf stop-error condition)))
                          (setf elapsed (/ (- (get-internal-real-time) start)
                                           internal-time-units-per-second))
                          (sb-thread:signal-semaphore stopped)))))
               (cl-weave:expect (sb-thread:wait-on-semaphore stopped :timeout 5) :to-be-truthy)
               (cl-weave:expect (null stop-error) :to-be-truthy)
               (cl-weave:expect (and elapsed (<= 0.18 elapsed 4)) :to-be-truthy)
               (cl-weave:expect (sb-thread:wait-on-semaphore received :timeout 3) :to-be-truthy)
               (cl-weave:expect (eq :cancelled status) :to-be-truthy)
               (sb-thread:join-thread stopper :timeout 2 :default nil)
               (cl-weave:expect (not (sb-thread:thread-alive-p stopper)) :to-be-truthy)
               (setf stopper nil)
               (cl-weave:expect
                (sb-thread:with-mutex ((grpc-kit::grpc-server-lock server))
                  (zerop (hash-table-count (grpc-kit::grpc-server-active server))))
                :to-be-truthy)
               (cl-weave:expect (and handler-thread (not (sb-thread:thread-alive-p handler-thread)))
                                :to-be-truthy)
               (cl-weave:expect
                (null (remove-if-not
                       (lambda (thread)
                         (let ((name (sb-thread:thread-name thread)))
                           (and name (search "http server " name))))
                       (set-difference (sb-thread:list-all-threads) before)))
                :to-be-truthy)))
        (sb-thread:signal-semaphore release)
        (when channel (grpc-kit:close-client-channel channel))
        (when receiver (sb-thread:join-thread receiver :timeout 3 :default nil))
        (when stopper (sb-thread:join-thread stopper :timeout 6 :default nil))
        (unless (grpc-kit::grpc-server-stopping-p server)
          (grpc-kit:stop-grpc-server server :graceful-timeout 1))))))
