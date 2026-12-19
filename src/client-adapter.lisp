(in-package #:grpc-kit)

(defun %client-connect (authority tls trust-anchors max-control-frames-per-second)
  (let* ((uri (format nil "~A://~A/" (if tls "https" "http") authority))
         (request (http-kit:make-http-request :method "POST" :uri uri))
         (tcp nil))
    (handler-case
        (progn
          (setf tcp (http-kit/network:open-http-tcp-stream request))
          (let ((stream (if tls
                            (funcall (http-kit/tls:make-http-tls-upgrader
                                      :verify :required :trust-anchors trust-anchors
                                      :alpn-protocols '("h2"))
                                     tcp (http-kit:http-request-uri request))
                            tcp)))
            (when (and tls (not (equal "h2" (http-kit/tls:http-tls-selected-alpn-protocol stream))))
              (close stream)
              (error 'grpc-status-error :code :unavailable))
            (values (http-kit/http2:make-http2-connection :stream stream :close-stream #'close
                                                         :max-control-frames max-control-frames-per-second
                                                         :max-control-window 1.0d0) uri)))
      (error (condition)
        (when tcp (ignore-errors (close tcp)))
        (if (typep condition 'grpc-status-error) (error condition)
            (error 'grpc-status-error :code :unavailable))))))

(defun %client-close (connection)
  (http-kit/http2:close-http2-connection connection))

(defun %client-open (connection uri path headers)
  (http-kit/http2:open-http2-client-stream
   connection
   (http-kit:make-http-request
    :method "POST" :uri (concatenate 'string (subseq uri 0 (1- (length uri))) path)
    :headers (mapcar (lambda (entry) (http-kit:make-http-header (car entry) (cdr entry))) headers))))

(defun %client-write (stream bytes)
  (http-kit/http2:write-http2-client-stream-data stream bytes))

(defun %client-end (stream)
  (http-kit/http2:end-http2-client-stream stream))

(defun %client-cancel (stream)
  (http-kit/http2:cancel-http2-client-stream stream))

(defun %client-headers (stream)
  (multiple-value-bind (status headers) (http-kit/http2:read-http2-client-stream-headers stream)
    (values status (%client-header-pairs headers))))

(defun %client-header-pairs (headers)
  (mapcar (lambda (header) (cons (http-kit:http-header-name header)
                                 (http-kit:http-header-content header))) headers))

(defun %client-chunk (stream)
  (http-kit/http2:read-http2-client-stream-chunk stream))

(defun %client-trailers (stream)
  (%client-header-pairs (http-kit/http2:read-http2-client-stream-trailers stream)))

(defun %client-error-code (condition)
  (typecase condition
    (http-kit:http-connection-error
     (let ((cause (http-kit:http-connection-error-cause condition)))
       (if (and (consp cause) (eq (first cause) :rst-stream))
           (case (third cause) (7 :unavailable) (8 :cancelled)
                 (11 :resource-exhausted) (12 :permission-denied) (otherwise :internal))
           :unavailable)))
    (http-kit:http-protocol-error
     (if (eql 11 (http-kit:http-protocol-error-http2-error-code condition))
         :resource-exhausted :internal))
    (t :unavailable)))
