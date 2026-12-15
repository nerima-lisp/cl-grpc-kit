(in-package #:grpc-kit)

(defun status-number (name)
  (check-type name symbol)
  (or (position name +status-codes+)
      (error (quote grpc-error))))

(defun status-name (number)
  (check-type number integer)
  (unless (<= 0 number 16) (error (quote grpc-error)))
  (nth number +status-codes+))
