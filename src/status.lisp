(in-package #:grpc-kit)

(define-condition grpc-error (error) ())

(define-condition grpc-status-error (grpc-error)
  ((code :initarg :code :reader grpc-status-code)
   (message :initarg :message :initform "" :reader grpc-status-message)
   (trailers :initarg :trailers :initform nil :reader grpc-status-trailers)))

(defparameter +status-codes+
  (quote (:ok :cancelled :unknown :invalid-argument :deadline-exceeded :not-found
          :already-exists :permission-denied :resource-exhausted :failed-precondition
          :aborted :out-of-range :unimplemented :internal :unavailable :data-loss
          :unauthenticated)))

(defun http-status-code (http-status)
  (check-type http-status integer)
  (case http-status
    (400 :internal) (401 :unauthenticated) (403 :permission-denied)
    (404 :unimplemented) ((429 502 503 504) :unavailable)
    (otherwise :unknown)))

(defun encode-status-message (message)
  (check-type message string)
  (with-output-to-string (stream)
    (loop for octet across (sb-ext:string-to-octets message :external-format :utf-8)
          do (if (and (<= 32 octet 126) (/= octet 37))
                 (write-char (code-char octet) stream)
                 (format stream "%~2,'0X" octet)))))

(defun decode-status-message (message)
  (check-type message string)
  (let ((input (sb-ext:string-to-octets message :external-format :utf-8))
        (output (make-array 0 :element-type (quote (unsigned-byte 8))
                              :adjustable t :fill-pointer 0)))
    (loop for position from 0 below (length input)
          for octet = (aref input position)
          do (let ((high (and (= octet 37) (< (+ position 2) (length input))
                              (digit-char-p (code-char (aref input (1+ position))) 16)))
                   (low (and (= octet 37) (< (+ position 2) (length input))
                             (digit-char-p (code-char (aref input (+ position 2))) 16))))
               (if (and high low)
                   (progn (vector-push-extend (+ (* high 16) low) output) (incf position 2))
                   (vector-push-extend octet output))))
    (handler-case (sb-ext:octets-to-string output :external-format :utf-8) (error () message))))
