(in-package #:grpc-kit)

(defstruct (client-channel (:constructor %make-client-channel)) connection uri)

(defstruct (client-call (:constructor %make-client-call))
  stream path request-type response-type kind compression deadline
  (reader (make-frame-reader)) pending status raw-headers trailers encoding
  (state :open) (lock (sb-thread:make-mutex :name "gRPC call"))
  (changed (sb-thread:make-waitqueue :name "gRPC call completion")))

(defun make-client-channel (authority &key tls trust-anchors (max-control-frames-per-second 16384))
  "Open an HTTP/2 connection to AUTHORITY; TLS uses TRUST-ANCHORS.
MAX-CONTROL-FRAMES-PER-SECOND is a positive integer and defaults to 16384."
  (check-type authority string)
  (check-type max-control-frames-per-second (integer 1 *))
  (multiple-value-bind (connection uri) (%client-connect authority tls trust-anchors max-control-frames-per-second)
    (%make-client-channel :connection connection :uri uri)))

(defun close-client-channel (channel)
  "Close CHANNEL and its connection."
  (%client-close (client-channel-connection channel)))

(defun %call-failure (call code)
  (sb-thread:with-mutex ((client-call-lock call))
    (when (eq (client-call-state call) :open)
      (setf (client-call-state call) code)
      (sb-thread:condition-broadcast (client-call-changed call))
      t)))

(defun %call-check (call)
  (sb-thread:with-mutex ((client-call-lock call))
    (unless (member (client-call-state call) '(:open :done))
      (error 'grpc-status-error :code (client-call-state call)))))

(defun %call-transport (call function)
  (%call-check call)
  (handler-case (funcall function)
    (grpc-error (condition) (error condition))
    (error (condition)
      (%call-check call)
      (error 'grpc-status-error :code (%client-error-code condition)))))

(defun cancel-client-call (call)
  "Cancel an active CALL and send HTTP/2 CANCEL to its peer."
  (when (%call-failure call :cancelled)
    (ignore-errors (%client-cancel (client-call-stream call))))
  nil)

(defun %client-watch-deadline (call)
  (sb-thread:make-thread
   (lambda ()
     (let ((expired nil))
       (sb-thread:with-mutex ((client-call-lock call))
         (loop while (eq (client-call-state call) :open)
               for remaining = (/ (- (client-call-deadline call) (get-internal-real-time))
                                  internal-time-units-per-second)
               do (if (<= remaining 0)
                      (progn (setf (client-call-state call) :deadline-exceeded expired t) (return))
                      (sb-thread:condition-wait (client-call-changed call) (client-call-lock call)
                                                :timeout remaining))))
       (when expired (ignore-errors (%client-cancel (client-call-stream call))))))
   :name "gRPC deadline"))

(defun open-client-call (channel &key path request-type response-type kind deadline metadata (compression "identity"))
  "Open an RPC. DEADLINE is an absolute GET-INTERNAL-REAL-TIME value, or NIL."
  (check-type path string)
  (check-type request-type symbol)
  (check-type response-type symbol)
  (unless (and (plusp (length path)) (char= (char path 0) #\/) (member kind '(:unary :server-streaming :client-streaming :bidi-streaming))
               (member compression '("identity" "gzip") :test #'string=))
    (error 'grpc-status-error :code :invalid-argument))
  (let* ((encoded (mapcar (lambda (entry) (cons (car entry) (encode-metadata-entry (car entry) (cdr entry)))) metadata))
         (remaining (and deadline (- deadline (get-internal-real-time))))
         (headers (append (list (cons "te" "trailers") (cons "content-type" "application/grpc")
                                (cons "grpc-accept-encoding" "gzip"))
                          (unless (assoc "user-agent" encoded :test #'string=)
                            (list (cons "user-agent" "cl-grpc-kit/0.1.0")))
                          (unless (string= compression "identity") (list (cons "grpc-encoding" compression)))
                          (when remaining
                            (when (<= remaining 0) (error 'grpc-status-error :code :deadline-exceeded))
                            (list (cons "grpc-timeout" (encode-timeout (ceiling (* remaining 1000000000) internal-time-units-per-second)))))
                          encoded))
         (stream (handler-case (%client-open (client-channel-connection channel) (client-channel-uri channel) path headers)
                   (error (condition) (error 'grpc-status-error :code (%client-error-code condition)))))
         (call (%make-client-call :stream stream :path path :request-type request-type :response-type response-type
                                  :kind kind :compression compression :deadline deadline)))
    (when deadline (%client-watch-deadline call))
    call))

(defun client-call-send (call message)
  "Encode and send one request MESSAGE on CALL."
  (unless (typep message (client-call-request-type call))
    (error 'grpc-status-error :code :invalid-argument))
  (let* ((compression (client-call-compression call))
         (bytes (grpc-kit/protobuf:encode-message message)))
    (%call-transport call (lambda () (%client-write (client-call-stream call)
                             (encode-frame (compress-message bytes compression)
                                           :compressed (string= compression "gzip")))))))

(defun client-call-end (call)
  "Half-close the request side of CALL."
  (%call-transport call (lambda () (%client-end (client-call-stream call)))))

(defun %client-metadata (headers)
  (loop for (name . value) in headers
        unless (or (member name '("content-type" "te") :test #'string-equal)
                   (and (>= (length name) 5) (string-equal name "grpc-" :end1 5)))
          collect (cons name (decode-metadata-entry name value))))

(defun client-call-headers (call)
  "Return response HEADERS metadata, waiting for it if necessary."
  (unless (client-call-status call)
    (multiple-value-bind (status headers) (%call-transport call (lambda () (%client-headers (client-call-stream call))))
      (setf (client-call-status call) status (client-call-raw-headers call) headers
            (client-call-encoding call) (cdr (assoc "grpc-encoding" headers :test #'string-equal)))))
  (%client-metadata (client-call-raw-headers call)))

(defun %client-finish (call)
  (let* ((trailers (%call-transport call (lambda () (%client-trailers (client-call-stream call)))))
         (status-text (or (cdr (assoc "grpc-status" trailers :test #'string-equal))
                          (cdr (assoc "grpc-status" (client-call-raw-headers call) :test #'string-equal))))
         (message (or (cdr (assoc "grpc-message" trailers :test #'string-equal))
                      (cdr (assoc "grpc-message" (client-call-raw-headers call) :test #'string-equal)) ""))
         (number (and status-text (ignore-errors (parse-integer status-text :junk-allowed nil))))
         (code (if (and number (<= 0 number 16)) (status-name number)
                   (http-status-code (client-call-status call)))))
    (setf (client-call-trailers call) (%client-metadata (if (and status-text (null trailers))
                                                             (client-call-raw-headers call) trailers)))
    (sb-thread:with-mutex ((client-call-lock call))
      (when (eq (client-call-state call) :open)
        (setf (client-call-state call) :done)
        (sb-thread:condition-broadcast (client-call-changed call))))
    (%call-check call)
    (unless (eq code :ok)
      (error 'grpc-status-error :code code :message (decode-status-message message)
                                :trailers (client-call-trailers call)))
    :end))

(defun client-call-receive (call)
  "Return one decoded response or :END; signal GRPC-STATUS-ERROR on failure."
  (%call-check call)
  (client-call-headers call)
  (loop
    (%call-check call)
    (when (client-call-pending call)
      (let* ((item (pop (client-call-pending call)))
             (bytes (decompress-message (cdr item) (= (car item) 1) (client-call-encoding call))))
        (return (grpc-kit/protobuf:decode-message (client-call-response-type call) bytes))))
    (let ((chunk (%call-transport call (lambda () (%client-chunk (client-call-stream call))))))
      (when (eq chunk :end)
        (unless (zerop (frame-reader-prefix-size (client-call-reader call)))
          (error 'grpc-status-error :code :internal))
        (return (%client-finish call)))
      (setf (client-call-pending call) (feed-frame-reader (client-call-reader call) chunk)))))
