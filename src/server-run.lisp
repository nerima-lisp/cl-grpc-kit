(in-package #:grpc-kit)

(defun monotonic-seconds ()
  (/ (get-internal-real-time) internal-time-units-per-second))

(defun cancel-call (context &optional (reason :cancelled))
  (when (claim-call-terminal context reason)
    (unwind-protect
         (finish-call context reason "" nil)
      (sb-thread:with-mutex ((grpc-context-lock context))
        (setf (grpc-context-cancelled-p context) t)
        (sb-thread:condition-broadcast (grpc-context-changed context)))
      (adapter-wake-reader (grpc-context-adapter context)))
    t))

(defun finish-context (context)
  (sb-thread:with-mutex ((grpc-context-lock context))
    (setf (grpc-context-finished-p context) t)
    (sb-thread:condition-broadcast (grpc-context-changed context))))

(defun watch-deadline (context)
  (sb-thread:make-thread
   (lambda ()
     (let ((expired nil))
       (sb-thread:with-mutex ((grpc-context-lock context))
         (loop until (or (grpc-context-finished-p context) (grpc-context-cancelled-p context))
               for remaining = (- (grpc-context-deadline context) (monotonic-seconds))
               do (if (<= remaining 0)
                      (progn (setf expired t) (return))
                      (unless (sb-thread:condition-wait (grpc-context-changed context)
                                                        (grpc-context-lock context) :timeout remaining)
                        (sb-thread:grab-mutex (grpc-context-lock context))))))
       (when expired (cancel-call context :deadline-exceeded))))
   :name "gRPC deadline"))

(defun request-metadata (headers)
  (loop for (name . value) in (adapter-header-pairs headers)
        unless (or (member name (quote ("content-type" "te" "grpc-timeout" "grpc-encoding"
                                        "grpc-accept-encoding")) :test (function string=))
                   (and (plusp (length name)) (char= (char name 0) #\:)))
          collect (cons name (decode-metadata-entry name value))))

(defun grpc-content-type-p (value)
  (and (stringp value)
       (or (string= value "application/grpc")
           (and (> (length value) 17) (string= value "application/grpc+" :end1 17)))))

(defun serve-grpc-call (server path headers adapter)
  (check-type server grpc-server)
  (check-type path string)
  (check-type headers list)
  (check-type adapter grpc-adapter)
  (sb-thread:with-mutex ((grpc-server-lock server))
    (when (grpc-server-stopping-p server) (error (quote grpc-status-error) :code :cancelled)))
  (let* ((entry (gethash path (grpc-server-methods server)))
         (content-type (adapter-header-value headers "content-type")))
    (unless (grpc-content-type-p content-type)
      (funcall (grpc-adapter-headers adapter) 415 nil)
      (funcall (grpc-adapter-trailers adapter) nil)
      (return-from serve-grpc-call nil))
    (unless entry
      (funcall (grpc-adapter-trailers-only adapter) 200
               (list (cons "content-type" "application/grpc") (cons "grpc-status" "12")))
      (return-from serve-grpc-call nil))
    (let* ((method (car entry))
           (timeout (adapter-header-value headers "grpc-timeout"))
           (context (%make-grpc-context
                     :metadata (request-metadata headers)
                     :deadline (when timeout (+ (monotonic-seconds) (/ (decode-timeout timeout) 1000000000)))
                     :peer (funcall (grpc-adapter-peer adapter)) :adapter adapter
                     :encoding (adapter-header-value headers "grpc-encoding")
                     :request-type (rpc-method-request-type method)
                     :response-type (rpc-method-response-type method)))
           (timer nil))
      (sb-thread:with-mutex ((grpc-server-lock server))
        (when (grpc-server-stopping-p server) (error (quote grpc-status-error) :code :cancelled))
        (setf (gethash context (grpc-server-active server)) t))
      (unwind-protect
           (progn
             (when (grpc-context-deadline context) (setf timer (watch-deadline context)))
             (handler-case
                 (progn (invoke-rpc-handler method (cdr entry) context)
                        (unless (grpc-call-cancelled-p context) (complete-call context :ok "" nil)))
               (grpc-adapter-unsupported (condition) (error condition))
               (grpc-status-error (condition)
                 (unless (grpc-call-cancelled-p context)
                   (complete-call context (grpc-status-code condition)
                                (grpc-status-message condition) (grpc-status-trailers condition))))
               (error ()
                 (unless (grpc-call-cancelled-p context) (complete-call context :unknown "" nil)))))
        (finish-context context)
        (when timer (sb-thread:join-thread timer))
        (sb-thread:with-mutex ((grpc-server-lock server))
          (remhash context (grpc-server-active server))
          (sb-thread:condition-broadcast (grpc-server-changed server)))))
    nil))

(defun start-grpc-server (server &key (host "127.0.0.1") (port 0) (transport :h2c)
                                      certificate-chain private-key
                                      (max-control-frames-per-second 16384))
  (check-type server grpc-server)
  (check-type host string)
  (check-type port (integer 0 65535))
  (check-type max-control-frames-per-second (integer 1 *))
  (let ((listener (make-http-listener-adapter
                   host port transport certificate-chain private-key
                   (lambda (path headers adapter)
                     (serve-grpc-call server path headers adapter))
                   :max-control-frames-per-second max-control-frames-per-second)))
    (sb-thread:with-mutex ((grpc-server-lock server))
      (when (or (grpc-server-listener server) (grpc-server-stopping-p server))
        (error "Server already started"))
      (setf (grpc-server-listener server) listener))
    (funcall (grpc-listener-adapter-start listener))))

(defun stop-grpc-server (server &key (graceful-timeout 30))
  (check-type server grpc-server)
  (check-type graceful-timeout (real 0 *))
  (let ((end (+ (monotonic-seconds) graceful-timeout))
        (remaining nil)
        (listener nil)
        (shutdown-started-p nil))
    (sb-thread:with-mutex ((grpc-server-lock server))
      (when (grpc-server-stopping-p server)
        (loop for wait = (- (+ end 2) (monotonic-seconds))
              while (and (not (grpc-server-stopped-p server)) (plusp wait))
              do (unless
                     (sb-thread:condition-wait (grpc-server-changed server)
                                               (grpc-server-lock server)
                                               :timeout
                                               wait)
                   (error "gRPC server shutdown timed out")))
        (unless (grpc-server-stopped-p server)
          (error "gRPC server shutdown timed out"))
        (when (grpc-server-stop-error server)
          (error (grpc-server-stop-error server)))
        (return-from stop-grpc-server
          server))
      (setf (grpc-server-stopping-p server) t
            listener (grpc-server-listener server)))
    (handler-case (progn
                    (when listener
                      (adapter-stop-accepting listener))
                    (sb-thread:with-mutex ((grpc-server-lock server))
                      (loop while (and
                                   (plusp
                                    (hash-table-count
                                     (grpc-server-active server)))
                                   (> end (monotonic-seconds)))
                            do (unless
                                   (sb-thread:condition-wait
                                    (grpc-server-changed server)
                                    (grpc-server-lock server)
                                    :timeout
                                    (max 0 (- end (monotonic-seconds))))
                                 (sb-thread:grab-mutex
                                  (grpc-server-lock server))
                                 (return)))
                      (maphash
                       (lambda (context value)
                         (declare (ignore value))
                         (push context remaining))
                       (grpc-server-active server)))
                    (dolist (context remaining)
                      (cancel-call context :cancelled))
                    (when listener
                      (setf shutdown-started-p t)
                      (adapter-force-shutdown listener))
                    (sb-thread:with-mutex ((grpc-server-lock server))
                      (setf (grpc-server-stopped-p server) t)
                      (sb-thread:condition-broadcast
                       (grpc-server-changed server)))
                    server)
      (error (condition)
        (when (and listener (not shutdown-started-p))
          (handler-case (adapter-force-shutdown listener)
            (error (cleanup-error)
              (setf condition (make-condition (quote simple-error)
                                              :format-control
                                              "Shutdown failed: ~A; forced cleanup also failed: ~A"
                                              :format-arguments
                                              (list condition cleanup-error))))))
        (sb-thread:with-mutex ((grpc-server-lock server))
          (setf (grpc-server-stopped-p server) t
                (grpc-server-stop-error server) condition)
          (sb-thread:condition-broadcast (grpc-server-changed server)))
        (error condition)))))
