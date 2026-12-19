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
                 (cl-weave:expect (= errors 2) :to-be-truthy))))
