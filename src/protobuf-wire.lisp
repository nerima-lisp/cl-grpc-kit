(in-package #:grpc-kit/protobuf)

(progn
  (define-condition protobuf-error (error) ())
  (define-condition protobuf-definition-error (protobuf-error)
    ((reason :initarg :reason :reader protobuf-definition-error-reason))
    (:report (lambda (condition stream)
               (format stream "Invalid protobuf definition: ~A"
                       (protobuf-definition-error-reason condition))))))

(define-condition protobuf-decode-error (protobuf-error)
  ((reason :initarg :reason :reader protobuf-decode-error-reason))
  (:report (lambda (condition stream)
             (format stream "Invalid protobuf input: ~A"
                     (protobuf-decode-error-reason condition)))))

(defun wire-error (reason)
  (error (quote protobuf-decode-error) :reason reason))

(defun write-varint (number output)
  (loop while (>= number 128)
        do (vector-push-extend (logior 128 (logand number 127)) output)
           (setf number (ash number -7)))
  (vector-push-extend number output))

(defun read-varint (input position end)
  (let ((value 0))
    (loop for index below 10
          do (when (>= position end) (wire-error "truncated varint"))
             (let ((octet (aref input position)))
               (incf position)
               (when (and (= index 9) (> octet 1))
                 (wire-error "varint exceeds 64 bits"))
               (setf value (logior value (ash (logand octet 127) (* 7 index))))
               (when (zerop (logand octet 128))
                 (return-from read-varint (values value position)))))
    (wire-error "varint exceeds ten octets")))

(defun zigzag-encode (number)
  (if (minusp number) (1- (* -2 number)) (* 2 number)))

(defun zigzag-decode (number)
  (if (oddp number) (- (ash (1+ number) -1)) (ash number -1)))

(defun read-fixed (input position end size)
  (when (> size (- end position)) (wire-error "truncated fixed value"))
  (values (loop for offset below size
                sum (ash (aref input (+ position offset)) (* 8 offset)))
          (+ position size)))

(defun write-fixed (number size output)
  (dotimes (offset size)
    (vector-push-extend (ldb (byte 8 (* 8 offset)) number) output)))

(defun read-length (input position end)
  (multiple-value-bind (size next) (read-varint input position end)
    (when (> size (- end next)) (wire-error "truncated length-delimited value"))
    (values next (+ next size))))

(defun read-tag (input position end)
  (multiple-value-bind (tag next) (read-varint input position end)
    (let ((number (ash tag -3))
          (wire-type (logand tag 7)))
      (unless (<= 1 number 536870911) (wire-error "invalid field number"))
      (unless (member wire-type (quote (0 1 2 5)))
        (wire-error "unsupported wire type"))
      (values number wire-type next))))

(defun skip-value (input position end wire-type)
  (case wire-type
    (0 (nth-value 1 (read-varint input position end)))
    (1 (nth-value 1 (read-fixed input position end 8)))
    (2 (nth-value 1 (read-length input position end)))
    (5 (nth-value 1 (read-fixed input position end 4)))
    (otherwise (wire-error "unsupported wire type"))))
