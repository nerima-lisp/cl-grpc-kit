(in-package #:grpc-kit)

(define-condition grpc-adapter-unsupported (grpc-error)
  ((operation :initarg :operation :reader grpc-adapter-unsupported-operation)))

(defstruct (grpc-adapter (:constructor make-grpc-adapter
                            (&key headers trailers-only trailers read write reset cancelled peer wake-reader)))
  headers trailers-only trailers read write reset cancelled peer wake-reader)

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
             (listener (apply (function http-kit:make-http-server)
                              (append arguments
                                      (list :on-event
                                            (lambda (event)
                                              (when (eq (getf event :type) :listener-stopped)
                                                (sb-thread:with-mutex (lock)
                                                  (setf coordinator sb-thread:*current-thread*)
                                                  (sb-thread:condition-broadcast wait)))))))))
        (make-grpc-listener-adapter
         :start (lambda () (http-kit:start-http-server listener) (http-kit:http-server-port listener))
         :stop-accepting (lambda () (http-kit:stop-http-server-listener listener))
         :force-shutdown
         (lambda ()
           (http-kit:stop-http-server listener :graceful-timeout 0.001)
           (let ((deadline (+ (get-internal-real-time) (* 2 internal-time-units-per-second))))
             (sb-thread:with-mutex (lock)
               (loop for remaining = (/ (- deadline (get-internal-real-time))
                                        internal-time-units-per-second)
                     while (and (null coordinator) (plusp remaining))
                     do (unless (sb-thread:condition-wait wait lock :timeout remaining) (error "HTTP server shutdown timed out"))))
             (unless coordinator (error "HTTP server shutdown timed out"))
             (multiple-value-bind (value status)
                 (sb-thread:join-thread coordinator
                                        :timeout (max 0 (/ (- deadline (get-internal-real-time))
                                                           internal-time-units-per-second))
                                        :default nil)
               (declare (ignore value))
               (when status (error "HTTP server shutdown coordinator did not finish: ~A" status))))))))))
