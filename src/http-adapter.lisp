(in-package #:grpc-kit)

(define-condition grpc-adapter-unsupported (grpc-error)
  ((operation :initarg :operation :reader grpc-adapter-unsupported-operation)))

(defstruct (grpc-adapter (:constructor make-grpc-adapter
                            (&key headers trailers-only trailers read write reset cancelled peer wake-reader)))
  headers trailers-only trailers read write reset cancelled peer wake-reader)

(defun shutdown-diagnostic-snapshot (id started phase coordinator listener)
  (ignore-errors
    (format t "SHUTDOWN-EVENT-SNAPSHOT id=~A port=~S phase=~A elapsed=~S coordinator=~S state=~S connections=~S threads=~S~%"
            id (http-kit:http-server-port listener) phase (and started (/ (- (get-internal-real-time) started) internal-time-units-per-second))
            coordinator (http-kit::http-server-state listener) (http-kit::http-server-connection-count listener)
            (mapcar #'sb-thread:thread-name (sb-thread:list-all-threads)))
    (finish-output)))

(defun shutdown-diagnostic-backtraces (id)
  (let ((output *standard-output*))
    (dolist (thread (sb-thread:list-all-threads))
      (when (equal (sb-thread:thread-name thread) "http server connection")
        (let ((target thread))
          (handler-case
              (progn
                (format output "SHUTDOWN-BACKTRACE-REQUEST id=~A thread=~S alive=~S~%"
                        id target (sb-thread:thread-alive-p target))
                (finish-output output)
                (sb-thread:interrupt-thread
                 target
                 (lambda ()
                   (handler-case
                       (progn
                         (format output "SHUTDOWN-BACKTRACE-BEGIN id=~A thread=~S~%" id target)
                         (sb-debug:print-backtrace :stream output :from :interrupted-frame :count 40)
                         (format output "SHUTDOWN-BACKTRACE-END id=~A thread=~S~%" id target)
                         (finish-output output))
                     (error (condition)
                       (format output "SHUTDOWN-BACKTRACE-ERROR id=~A error=~S~%" id (princ-to-string condition))
                       (finish-output output))))))
            (error (condition)
              (format output "SHUTDOWN-BACKTRACE-REQUEST-ERROR id=~A thread=~S error=~S~%"
                      id target (princ-to-string condition))
              (finish-output output))))))))

(progn
  (defstruct (grpc-listener-adapter (:constructor make-grpc-listener-adapter
                                       (&key start stop-accepting force-shutdown)))
    start stop-accepting force-shutdown)

  (defun adapter-header-value (headers name)
    (http-kit:http-header-value headers name))

  (defun adapter-header-pairs (headers)
    (mapcar (lambda (header) (cons (http-kit:http-header-name header)
                                   (http-kit:http-header-content header))) headers))

  (defun http-stream-adapter (stream)
    (make-grpc-adapter
     :headers (lambda (status headers)
                (http-kit/http2:write-http2-stream-headers stream :status status :headers headers))
     :trailers-only (lambda (status headers)
                      (http-kit/http2:write-http2-stream-headers
                       stream :status status :headers headers :end-stream-p t))
     :trailers (lambda (headers) (http-kit/http2:end-http2-stream stream :trailers headers))
     :read (lambda () (http-kit/http2:read-http2-stream-chunk stream))
     :write (lambda (bytes) (http-kit/http2:write-http2-stream-data stream bytes))
     :reset (lambda () (http-kit/http2:reset-http2-stream stream 8))
     :cancelled (lambda () (http-kit/http2:http2-stream-cancelled-p stream))
     :peer (lambda () (http-kit:current-http-peer))
     :wake-reader (lambda () nil)))

  (defun adapter-finish-deadline (adapter headers headers-sent-p)
    (check-type adapter grpc-adapter)
    (check-type headers list)
    (handler-case
        (if headers-sent-p
            (funcall (grpc-adapter-trailers adapter) headers)
            (funcall (grpc-adapter-trailers-only adapter) 200
                     (cons (cons "content-type" "application/grpc") headers)))
      (http-kit:http-protocol-error (condition)
        (multiple-value-bind (cancelled reason) (funcall (grpc-adapter-cancelled adapter))
          (unless (and cancelled (eq condition reason))
            (error condition))))))

  (defun adapter-wake-reader (adapter)
    (funcall (grpc-adapter-wake-reader adapter)))

  (defun adapter-stop-accepting (listener)
    (funcall (grpc-listener-adapter-stop-accepting listener)))

  (defun adapter-force-shutdown (listener)
    (funcall (grpc-listener-adapter-force-shutdown listener)))

  (defun make-http-listener-adapter (host port transport certificate-chain private-key dispatch
                                     &key (max-control-frames-per-second 16384))
    (let ((arguments (list :transport transport :host host :port port
                           :http2-max-control-frames max-control-frames-per-second
                           :stream-handler
                           (lambda (request stream)
                             (funcall dispatch (http-kit:http-request-target request)
                                      (http-kit:http-request-headers request)
                                      (http-stream-adapter stream))))))
      (when (eq transport :https)
        (setf arguments (append arguments (list :certificate-chain certificate-chain
                                                :private-key private-key))))
      (let* ((lock (sb-thread:make-mutex))
             (wait (sb-thread:make-waitqueue))
             (coordinator nil)
             (diagnostic-id (gensym "SERVER-"))
             (diagnostic-start nil)
             (listener (apply (function http-kit:make-http-server)
                              (append arguments
                                      (list :on-event
                                            (lambda (event)
                                              (ignore-errors
                                                (format t "SHUTDOWN-EVENT id=~A elapsed=~S type=~S port=~S worker-count=~S deferred-store=~S~%"
                                                        diagnostic-id
                                                        (and diagnostic-start (/ (- (get-internal-real-time) diagnostic-start)
                                                                                 internal-time-units-per-second))
                                                        (getf event :type) (getf event :port) (getf event :worker-count)
                                                        (getf event :ticket-key-store-destruction-deferred-p))
                                                (finish-output))
                                              (when (eq (getf event :type) :listener-stopped)
                                                (sb-thread:with-mutex (lock)
                                                  (setf coordinator sb-thread:*current-thread*)
                                                  (sb-thread:condition-broadcast wait)
                                                  (ignore-errors
                                                    (format t "SHUTDOWN-EVENT-DELIVERED id=~A elapsed=~S~%" diagnostic-id
                                                            (and diagnostic-start (/ (- (get-internal-real-time) diagnostic-start)
                                                                                     internal-time-units-per-second)))
                                                    (finish-output))))))))))
        (make-grpc-listener-adapter
         :start (lambda () (http-kit:start-http-server listener) (http-kit:http-server-port listener))
         :stop-accepting (lambda ()
                           (setf diagnostic-start (get-internal-real-time))
                           (shutdown-diagnostic-snapshot diagnostic-id diagnostic-start :stop-start coordinator listener)
                           (http-kit:stop-http-server-listener listener))
         :force-shutdown
         (lambda ()
           (http-kit:stop-http-server listener :graceful-timeout 0.001)
           (let ((deadline (+ (get-internal-real-time) (* 2 internal-time-units-per-second))))
             (sb-thread:with-mutex (lock)
               (loop for remaining = (/ (- deadline (get-internal-real-time))
                                        internal-time-units-per-second)
                     while (and (null coordinator) (plusp remaining))
                     do (unless (sb-thread:condition-wait wait lock :timeout remaining)
                          (shutdown-diagnostic-snapshot diagnostic-id diagnostic-start :wait-timeout coordinator listener)
                          (shutdown-diagnostic-backtraces diagnostic-id)
                          (error "HTTP server shutdown timed out"))))
             (unless coordinator
               (shutdown-diagnostic-snapshot diagnostic-id diagnostic-start :deadline coordinator listener)
               (shutdown-diagnostic-backtraces diagnostic-id)
               (error "HTTP server shutdown timed out"))
             (multiple-value-bind (value status)
                 (sb-thread:join-thread coordinator
                                        :timeout (max 0 (/ (- deadline (get-internal-real-time))
                                                           internal-time-units-per-second))
                                        :default nil)
               (declare (ignore value))
               (shutdown-diagnostic-snapshot diagnostic-id diagnostic-start :join-result coordinator listener)
               (when status (error "HTTP server shutdown coordinator did not finish: ~A" status))))))))))
