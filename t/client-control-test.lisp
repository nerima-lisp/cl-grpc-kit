(in-package #:grpc-kit/test)

(defun control-test-no-delay (stream)
  (let ((socket (http-kit/network::%network-stream-socket stream)))
    (unless socket (error "Missing test socket"))
    (setf (sb-bsd-sockets:sockopt-tcp-nodelay socket) t)))

(defun control-test-read-exactly (stream size)
  (let ((buffer (make-array size :element-type '(unsigned-byte 8))) (position 0))
    (loop while (< position size)
          for next = (read-sequence buffer stream :start position)
          do (when (= next position) (return-from control-test-read-exactly nil))
             (setf position next))
    buffer))

(defun control-test-peer (listener count updates done)
  (let ((stream (http-kit/network:accept-http-tcp-stream listener :timeout 5)))
    (unwind-protect
         (progn
           (control-test-no-delay stream)
           (unless (control-test-read-exactly stream 24) (error "Missing HTTP/2 preface"))
           (write-sequence (http-kit/http2::%h2-frame-wire 4 0 0 #()) stream)
           (finish-output stream)
           (loop with completed = 0
                 while (< completed count)
                 for header = (control-test-read-exactly stream 9)
                 while header
                 for size = (+ (ash (aref header 0) 16) (ash (aref header 1) 8) (aref header 2))
                 for type = (aref header 3)
                 for flags = (aref header 4)
                 for id = (logand #x7fffffff (+ (ash (aref header 5) 24) (ash (aref header 6) 16)
                                                  (ash (aref header 7) 8) (aref header 8)))
                 do (unless (control-test-read-exactly stream size) (return))
                    (when (and (= type 0) (logbitp 0 flags))
                      (write-sequence
                       (apply #'concatenate '(vector (unsigned-byte 8))
                              (append (loop repeat updates collect
                                            (http-kit/http2::%h2-frame-wire 8 0 0 #(0 0 0 1)))
                                      (list (http-kit/http2::%h2-frame-wire
                                             1 5 id (http-kit/http2::%h2-encode-header-block
                                                     '((":status" . "200") ("grpc-status" . "0")))))))
                       stream)
                      (finish-output stream)
                      (incf completed)))
           (sb-thread:wait-on-semaphore done :timeout 5))
      (close stream))))

(defun control-test-run (count updates &optional limit)
  (let* ((listener (http-kit/network:open-http-tcp-listener :host "127.0.0.1" :port 0))
         (done (sb-thread:make-semaphore))
         (peer-error nil)
         (peer (sb-thread:make-thread
                (lambda () (handler-case (control-test-peer listener count updates done)
                             (error (condition) (setf peer-error condition))))))
         (channel nil) (success nil))
    (unwind-protect
         (sb-ext:with-timeout 15
           (setf channel (apply #'grpc-kit:make-client-channel
                                (format nil "127.0.0.1:~D" (http-kit/network:http-network-listener-port listener))
                                (when limit (list :max-control-frames-per-second limit))))
           (control-test-no-delay (http-kit/http2::%http2-connection-stream
                                   (grpc-kit::client-channel-connection channel)))
           (dotimes (index count)
             (declare (ignorable index))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Unary" :kind :unary
                                                    :request-type 'client-example :response-type 'client-example)))
               (grpc-kit:client-call-send call (make-instance 'client-example))
               (grpc-kit:client-call-end call)
               (unless (eq :end (grpc-kit:client-call-receive call))
                 (error "Unexpected response"))))
           (setf success t))
      (sb-thread:signal-semaphore done)
      (when channel (ignore-errors (grpc-kit:close-client-channel channel)))
      (ignore-errors (http-kit/network:close-http-tcp-listener listener))
      (when (eq :timeout (sb-thread:join-thread peer :timeout 5 :default :timeout))
        (error "Control test peer did not finish"))
      (when (and success peer-error) (error peer-error)))))

(cl-weave:describe "client control frame limit"
  (cl-weave:it "accepts 300 calls with one WINDOW_UPDATE per call by default"
    (cl-weave:expect (control-test-run 300 1) :to-be-truthy))
  (cl-weave:it "honors the exact configured frame limit"
    (cl-weave:expect (control-test-run 1 4 5) :to-be-truthy))
  (cl-weave:it "reports RESOURCE_EXHAUSTED when an explicit limit is exceeded"
    (cl-weave:expect
     (handler-case (progn (control-test-run 1 4 4) nil)
       (grpc-kit:grpc-status-error (condition) (eq :resource-exhausted (grpc-kit:grpc-status-code condition))))
     :to-be-truthy))
  (cl-weave:it "rejects non-positive and non-integer limits before connecting"
    (dolist (limit '(0 -1 nil 1.5))
      (cl-weave:expect
       (handler-case (progn (grpc-kit:make-client-channel "127.0.0.1:1" :max-control-frames-per-second limit) nil)
         (type-error () t))
       :to-be-truthy)))
  (cl-weave:it "preserves the existing mapping for other transport errors"
    (dolist (pair '((1 . :internal) (nil . :internal)))
      (cl-weave:expect
       (eq (cdr pair) (grpc-kit::%client-error-code
                       (make-condition 'http-kit:http-protocol-error :message "test" :http2-error-code (car pair))))
       :to-be-truthy))
    (cl-weave:expect
     (eq :unavailable (grpc-kit::%client-error-code
                        (make-condition 'http-kit:http-connection-error :message "test" :cause :closed)))
     :to-be-truthy)))
