(in-package #:grpc-kit)

(define-condition grpc-adapter-unsupported (grpc-error)
  ((operation :initarg :operation :reader grpc-adapter-unsupported-operation)))

(defstruct (grpc-adapter (:constructor make-grpc-adapter
                            (&key headers trailers-only trailers read write reset cancelled peer)))
  headers trailers-only trailers read write reset cancelled peer)

(progn
  (defun http-stream-adapter (stream)
    (make-grpc-adapter
     :headers (lambda (status headers)
                (http-kit/http2:write-http2-stream-headers stream :status status :headers headers))
     :trailers-only (lambda (status headers)
                      (declare (ignore status headers))
                      (error (quote grpc-adapter-unsupported) :operation :trailers-only))
     :trailers (lambda (headers) (http-kit/http2:end-http2-stream stream :trailers headers))
     :read (lambda () (http-kit/http2:read-http2-stream-chunk stream))
     :write (lambda (bytes) (http-kit/http2:write-http2-stream-data stream bytes))
     :reset (lambda () (http-kit/http2:reset-http2-stream stream 8))
     :cancelled (lambda () nil)
     :peer (lambda () nil)))

  (defun adapter-finish-deadline (adapter headers)
    (check-type adapter grpc-adapter)
    (check-type headers list)
    (error (quote grpc-adapter-unsupported) :operation :finish-deadline))

  (defun adapter-stop-accepting (listener)
    (declare (ignore listener))
    (error (quote grpc-adapter-unsupported) :operation :stop-accepting))

  (defun adapter-force-shutdown (listener)
    (declare (ignore listener))
    (error (quote grpc-adapter-unsupported) :operation :force-shutdown)))
