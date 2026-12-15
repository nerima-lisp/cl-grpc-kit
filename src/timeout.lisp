(in-package #:grpc-kit)

(define-condition invalid-timeout (grpc-error) ())

(defparameter +timeout-units+
  (quote ((#\n . 1) (#\u . 1000) (#\m . 1000000) (#\S . 1000000000)
          (#\M . 60000000000) (#\H . 3600000000000))))

(defun encode-timeout (nanoseconds)
  (check-type nanoseconds (integer 1 *))
  (dolist (unit +timeout-units+ (error (quote invalid-timeout)))
    (let ((value (ceiling nanoseconds (cdr unit))))
      (when (<= value 99999999)
        (return (format nil "~D~C" value (car unit)))))))

(defun decode-timeout (text)
  (check-type text string)
  (let* ((length (length text))
         (unit (and (<= 2 length 9) (assoc (char text (1- length)) +timeout-units+))))
    (unless (and unit (every (lambda (char) (digit-char-p char 10)) (subseq text 0 (1- length))))
      (error (quote invalid-timeout)))
    (let ((value (parse-integer text :end (1- length))))
      (when (zerop value) (error (quote invalid-timeout)))
      (* value (cdr unit)))))
