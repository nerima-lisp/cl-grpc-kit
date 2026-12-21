(in-package #:grpc-kit/test)

(grpc-kit/protobuf:define-message client-example
  (client-value 1 :int32))

(defun client-test-server (request stream)
  (let ((reader (grpc-kit:make-frame-reader)) (messages nil)
        (path (http-kit:http-request-target request)))
    (when (search "/reset/" path)
      (http-kit/http2:reset-http2-stream stream (parse-integer path :start 7))
      (return-from client-test-server))
    (when (search "/http-status/" path)
      (http-kit/http2:write-http2-stream-headers stream :status (parse-integer path :start 13)
                                                  :headers (list (cons "content-type" "text/plain")))
      (http-kit/http2:write-http2-stream-data stream (sb-ext:string-to-octets "HTTP error" :external-format :utf-8))
      (http-kit/http2:end-http2-stream stream)
      (return-from client-test-server))
    (when (search "/http-absent/" path)
      (http-kit/http2:write-http2-stream-headers stream :status (parse-integer path :start 13))
      (http-kit/http2:write-http2-stream-data stream (sb-ext:string-to-octets "HTTP error" :external-format :utf-8))
      (http-kit/http2:end-http2-stream stream)
      (return-from client-test-server))
    (when (string= path "/http-binary/404")
      (http-kit/http2:write-http2-stream-headers stream :status 404)
      (http-kit/http2:write-http2-stream-data stream
                                             (make-array 5 :element-type '(unsigned-byte 8)
                                                         :initial-contents '(0 0 64 0 1)))
      (http-kit/http2:end-http2-stream stream)
      (return-from client-test-server))
    (when (string= path "/http-explicit")
      (http-kit/http2:write-http2-stream-headers stream :status 404 :headers (list (cons "content-type" "text/plain")))
      (http-kit/http2:write-http2-stream-data stream (sb-ext:string-to-octets "HTTP error" :external-format :utf-8))
      (http-kit/http2:end-http2-stream stream :trailers (list (cons "grpc-status" "7")))
      (return-from client-test-server))
    (when (search "/truncated/" path)
      (http-kit/http2:write-http2-stream-headers stream :status 200
                                                  :headers (list (cons "content-type" "application/grpc")))
      (http-kit/http2:write-http2-stream-data stream (make-array 1 :element-type '(unsigned-byte 8) :initial-element 0))
      (http-kit/http2:end-http2-stream stream :trailers (list (cons "grpc-status" (subseq path 11))))
      (return-from client-test-server))
    (when (string= path "/test.Service/Oversize")
      (http-kit/http2:write-http2-stream-headers stream :status 200
                                                  :headers (list (cons "content-type" "application/grpc")))
      (http-kit/http2:write-http2-stream-data stream
                                             (make-array 5 :element-type '(unsigned-byte 8)
                                                         :initial-contents '(0 0 64 0 1)))
      (handler-case
          (let ((block (make-array 65536 :element-type '(unsigned-byte 8) :initial-element 0)))
            (dotimes (index 64) (http-kit/http2:write-http2-stream-data stream block))
            (http-kit/http2:write-http2-stream-data stream (subseq block 0 1))
            (http-kit/http2:end-http2-stream stream :trailers (list (cons "grpc-status" "0"))))
        (http-kit:http-error () nil))
      (return-from client-test-server))
    (when (string= path "/test.Service/Failure")
      (http-kit/http2:write-http2-stream-headers stream :status 200)
      (http-kit/http2:end-http2-stream stream :trailers (list (cons "grpc-status" "7")
                                                              (cons "grpc-message" "not%20allowed")
                                                              (cons "x-tail" "end")))
      (return-from client-test-server))
    (when (string= path "/test.Service/MissingStatus")
      (http-kit/http2:write-http2-stream-headers stream :status 404)
      (http-kit/http2:end-http2-stream stream)
      (return-from client-test-server))
    (http-kit/http2:write-http2-stream-headers stream :status 200
                                                :headers (append (list (cons "content-type" "application/grpc")
                                                                       (cons "x-head" "start"))
                                                                 (when (string= path "/test.Service/Gzip")
                                                                   (list (cons "grpc-encoding" "gzip")))))
    (when (string= path "/test.Service/Early")
      (http-kit/http2:write-http2-stream-data stream
       (grpc-kit:encode-frame (grpc-kit/protobuf:encode-message (make-instance 'client-example :client-value 42))))
      (http-kit/http2:end-http2-stream stream :trailers (list (cons "grpc-status" "0")))
      (return-from client-test-server))
    (when (string= path "/test.Service/Pending")
      (let* ((bytes (grpc-kit/protobuf:encode-message (make-instance 'client-example :client-value 42)))
             (frame (grpc-kit:encode-frame bytes)))
        (http-kit/http2:write-http2-stream-data stream (concatenate '(vector (unsigned-byte 8)) frame frame)))
      (handler-case (http-kit/http2:read-http2-stream-chunk stream)
        (http-kit:http-protocol-error () nil))
      (return-from client-test-server))
    (loop for chunk = (http-kit/http2:read-http2-stream-chunk stream)
          until (eq chunk :end)
          do (dolist (message (grpc-kit:feed-frame-reader reader chunk))
               (push message messages)
               (when (string= path "/test.Service/Bidi")
                 (http-kit/http2:write-http2-stream-data stream (grpc-kit:encode-frame (cdr message))))))
    (unless (string= path "/test.Service/Bidi")
      (dolist (message (if (string= path "/test.Service/Client")
                           (subseq messages 0 (min 1 (length messages)))
                           (nreverse messages)))
        (http-kit/http2:write-http2-stream-data stream (grpc-kit:encode-frame (cdr message) :compressed (= 1 (car message))))))
    (when (string= path "/test.Service/Server")
      (http-kit/http2:write-http2-stream-data stream (grpc-kit:encode-frame (cdar messages))))
    (http-kit/http2:end-http2-stream stream :trailers (list (cons "grpc-status" "0") (cons "x-tail" "end")))))

(cl-weave:describe "gRPC response failure isolation"
  (cl-weave:it "keeps the channel usable after an oversized response"
    (let ((server (http-kit:make-http-server :transport :h2c :host "127.0.0.1" :port 0
                                             :stream-handler #'client-test-server))
          (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Oversize" :kind :unary
                                                    :request-type 'client-example :response-type 'client-example)))
               (grpc-kit:client-call-send call (make-instance 'client-example :client-value 1))
               (grpc-kit:client-call-end call)
               (cl-weave:expect
                (handler-case (progn (grpc-kit:client-call-receive call) nil)
                  (grpc-kit:grpc-status-error (condition)
                    (format t "oversize status: ~A~%" (grpc-kit:grpc-status-code condition))
                    (eq :resource-exhausted (grpc-kit:grpc-status-code condition)))) :to-be-truthy))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Unary" :kind :unary
                                                    :request-type 'client-example :response-type 'client-example)))
               (grpc-kit:client-call-send call (make-instance 'client-example :client-value 42))
               (grpc-kit:client-call-end call)
               (cl-weave:expect (= 42 (client-value (grpc-kit:client-call-receive call))) :to-be-truthy)
               (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy)))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server))))
  (cl-weave:it "maps missing gRPC status from HTTP responses"
    (let ((server (http-kit:make-http-server :transport :h2c :host "127.0.0.1" :port 0
                                             :stream-handler #'client-test-server))
          (channel nil) (results nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (dolist (prefix '("/http-status/" "/http-absent/"))
               (dolist (pair '((200 . :unknown) (400 . :internal) (401 . :unauthenticated)
                               (403 . :permission-denied) (404 . :unimplemented) (429 . :unavailable)
                               (500 . :unknown) (502 . :unavailable) (503 . :unavailable) (504 . :unavailable)))
                 (let ((call (grpc-kit:open-client-call channel :path (format nil "~A~D" prefix (car pair)) :kind :unary
                                                        :request-type 'client-example :response-type 'client-example)))
                   (grpc-kit:client-call-send call (make-instance 'client-example))
                   (grpc-kit:client-call-end call)
                   (let ((actual (handler-case (progn (grpc-kit:client-call-receive call) :ok)
                                   (grpc-kit:grpc-status-error (condition) (grpc-kit:grpc-status-code condition)))))
                     (format t "~A HTTP ~D status: ~A (expected ~A)~%" prefix (car pair) actual (cdr pair))
                     (push (eq actual (cdr pair)) results)))))
             (cl-weave:expect (every #'identity results) :to-be-truthy))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server))))
  (cl-weave:it "honors a deadline while awaiting an HTTP response status"
    (let* ((release (sb-thread:make-semaphore))
           (server (http-kit:make-http-server
                    :transport :h2c :host "127.0.0.1" :port 0
                    :stream-handler (lambda (request stream)
                                      (declare (ignore request))
                                      (http-kit/http2:write-http2-stream-headers stream :status 404
                                                                                  :headers (list (cons "content-type" "text/plain")))
                                      (http-kit/http2:write-http2-stream-data stream (sb-ext:string-to-octets "pending"))
                                      (sb-thread:wait-on-semaphore release :timeout 5))))
           (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (let ((call (grpc-kit:open-client-call channel :path "/pending" :kind :unary
                                                    :request-type 'client-example :response-type 'client-example
                                                    :deadline (+ (get-internal-real-time) (* 2 internal-time-units-per-second)))))
               (grpc-kit:client-call-send call (make-instance 'client-example))
               (grpc-kit:client-call-end call)
               (cl-weave:expect
                (handler-case (progn (grpc-kit:client-call-receive call) nil)
                  (grpc-kit:grpc-status-error (condition) (eq :deadline-exceeded (grpc-kit:grpc-status-code condition))))
                :to-be-truthy)))
        (sb-thread:signal-semaphore release)
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server))))
  (cl-weave:it "rejects invalid frames after a valid response without content type"
    (let* ((release (sb-thread:make-semaphore))
           (server (http-kit:make-http-server
                    :transport :h2c :host "127.0.0.1" :port 0
                    :stream-handler (lambda (request stream)
                                      (let ((frame (grpc-kit:encode-frame
                                                    (grpc-kit/protobuf:encode-message
                                                     (make-instance 'client-example :client-value 42))))
                                            (invalid (make-array 5 :element-type '(unsigned-byte 8)
                                                                  :initial-contents '(2 0 0 0 0))))
                                        (http-kit/http2:write-http2-stream-headers stream :status 200)
                                        (if (string= "/same" (http-kit:http-request-target request))
                                            (http-kit/http2:write-http2-stream-data stream
                                             (concatenate '(vector (unsigned-byte 8)) frame invalid))
                                            (progn
                                              (http-kit/http2:write-http2-stream-data stream frame)
                                              (sb-thread:wait-on-semaphore release :timeout 5)
                                              (http-kit/http2:write-http2-stream-data stream invalid)))
                                        (http-kit/http2:end-http2-stream stream :trailers (list (cons "grpc-status" "0")))))))
           (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (dolist (path '("/same" "/split"))
               (let ((call (grpc-kit:open-client-call channel :path path :kind :server-streaming
                                                      :request-type 'client-example :response-type 'client-example)))
                 (grpc-kit:client-call-send call (make-instance 'client-example))
                 (grpc-kit:client-call-end call)
                 (when (string= path "/split")
                   (cl-weave:expect (= 42 (client-value (grpc-kit:client-call-receive call))) :to-be-truthy)
                   (sb-thread:signal-semaphore release))
                 (cl-weave:expect
                  (handler-case (progn (grpc-kit:client-call-receive call) nil)
                    (grpc-kit:grpc-status-error (condition) (eq :internal (grpc-kit:grpc-status-code condition))))
                  :to-be-truthy))))
        (sb-thread:signal-semaphore release)
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server))))
  (cl-weave:it "keeps explicit status and rejects truncated gRPC frames"
    (let ((server (http-kit:make-http-server :transport :h2c :host "127.0.0.1" :port 0
                                             :stream-handler #'client-test-server))
          (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (dolist (pair '(("/truncated/0" . :internal) ("/truncated/7" . :permission-denied)
                             ("/http-explicit" . :permission-denied) ("/http-binary/404" . :unimplemented)))
               (let ((call (grpc-kit:open-client-call channel :path (car pair) :kind :unary
                                                      :request-type 'client-example :response-type 'client-example)))
                 (grpc-kit:client-call-send call (make-instance 'client-example))
                 (grpc-kit:client-call-end call)
                 (cl-weave:expect
                  (handler-case (progn (grpc-kit:client-call-receive call) nil)
                    (grpc-kit:grpc-status-error (condition) (eq (cdr pair) (grpc-kit:grpc-status-code condition))))
                  :to-be-truthy))))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server)))))

(cl-weave:describe "gRPC client"
  (cl-weave:it "exchanges messages through all four RPC kinds"
    (let ((server (http-kit:make-http-server :transport :h2c :host "127.0.0.1" :port 0
                                              :stream-handler #'client-test-server))
          (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (dolist (spec '((:unary . "/test.Service/Unary") (:server-streaming . "/test.Service/Server")
                             (:client-streaming . "/test.Service/Client") (:bidi-streaming . "/test.Service/Bidi")))
               (let* ((call (grpc-kit:open-client-call channel :path (cdr spec) :kind (car spec)
                                                      :request-type 'client-example :response-type 'client-example))
                      (message (make-instance 'client-example :client-value 42)))
                 (grpc-kit:client-call-send call message)
                 (when (eq (car spec) :bidi-streaming)
                   (cl-weave:expect (= 42 (client-value (grpc-kit:client-call-receive call))) :to-be-truthy))
                 (grpc-kit:client-call-end call)
                 (unless (eq (car spec) :bidi-streaming)
                   (cl-weave:expect (= 42 (client-value (grpc-kit:client-call-receive call))) :to-be-truthy))
                 (when (eq (car spec) :server-streaming)
                   (cl-weave:expect (= 42 (client-value (grpc-kit:client-call-receive call))) :to-be-truthy))
                 (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy)
                 (cl-weave:expect (equal (grpc-kit:client-call-headers call) '(("x-head" . "start"))) :to-be-truthy)
                 (cl-weave:expect (equal (grpc-kit:client-call-trailers call) '(("x-tail" . "end"))) :to-be-truthy))))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server)))))

(cl-weave:describe "gRPC client stream errors"
  (cl-weave:it "maps peer resets and keeps concurrent responses separate"
    (let ((server (http-kit:make-http-server :transport :h2c :host "127.0.0.1" :port 0
                                             :stream-handler #'client-test-server))
          (channel nil) (threads nil) (results (make-array 10 :initial-element nil)))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (dolist (pair '((7 . :unavailable) (8 . :cancelled) (11 . :resource-exhausted)
                             (12 . :permission-denied) (2 . :internal)))
               (let ((call (grpc-kit:open-client-call channel :path (format nil "/reset/~D" (car pair))
                                                      :kind :unary :request-type 'client-example :response-type 'client-example)))
                 (cl-weave:expect
                  (handler-case (progn (grpc-kit:client-call-receive call) nil)
                    (grpc-kit:grpc-status-error (condition) (eq (grpc-kit:grpc-status-code condition) (cdr pair))))
                  :to-be-truthy)))
             (dotimes (index 10)
               (let ((number index))
                 (push (sb-thread:make-thread
                        (lambda ()
                          (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Server"
                                                                 :kind :server-streaming
                                                                 :request-type 'client-example :response-type 'client-example)))
                            (grpc-kit:client-call-send call (make-instance 'client-example :client-value number))
                            (grpc-kit:client-call-end call)
                            (setf (aref results number) (and (= number (client-value (grpc-kit:client-call-receive call)))
                                                             (= number (client-value (grpc-kit:client-call-receive call)))
                                                             (eq :end (grpc-kit:client-call-receive call))))))) threads)))
             (dolist (thread threads) (sb-thread:join-thread thread))
             (cl-weave:expect (every #'identity results) :to-be-truthy))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server)))))

(cl-weave:describe "gRPC client status"
  (cl-weave:it "reports trailer status and maps a missing gRPC status from HTTP"
    (let ((server (http-kit:make-http-server :transport :h2c :host "127.0.0.1" :port 0
                                             :stream-handler #'client-test-server))
          (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (dolist (spec '(("/test.Service/Failure" :permission-denied "not allowed")
                             ("/test.Service/MissingStatus" :unimplemented "")))
               (let ((call (grpc-kit:open-client-call channel :path (first spec) :kind :unary
                                                      :request-type 'client-example :response-type 'client-example)))
                 (cl-weave:expect
                  (handler-case (progn (grpc-kit:client-call-receive call) nil)
                    (grpc-kit:grpc-status-error (condition)
                      (and (eq (grpc-kit:grpc-status-code condition) (second spec))
                           (equal (grpc-kit:grpc-status-message condition) (third spec))
                           (or (not (eq :permission-denied (second spec)))
                               (equal (grpc-kit:grpc-status-trailers condition) '(("x-tail" . "end")))))))
                  :to-be-truthy))))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server)))))

(cl-weave:describe "gRPC client deadlines"
  (cl-weave:it "cancels an expired stream on the server"
    (let* ((cancelled (sb-thread:make-semaphore))
           (server (http-kit:make-http-server
                    :transport :h2c :host "127.0.0.1" :port 0
                    :stream-handler (lambda (request stream)
                                      (declare (ignore request))
                                      (handler-case (loop (http-kit/http2:read-http2-stream-chunk stream))
                                        (http-kit:http-protocol-error (condition)
                                          (when (= 8 (http-kit:http-protocol-error-http2-error-code condition))
                                            (sb-thread:signal-semaphore cancelled)))))))
           (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Wait" :kind :bidi-streaming
                                                    :request-type 'client-example :response-type 'client-example
                                                    :deadline (+ (get-internal-real-time) (ceiling internal-time-units-per-second 10)))))
               (cl-weave:expect
                (handler-case (progn (grpc-kit:client-call-receive call) nil)
                  (grpc-kit:grpc-status-error (condition) (eq :deadline-exceeded (grpc-kit:grpc-status-code condition))))
                :to-be-truthy)
               (cl-weave:expect (sb-thread:wait-on-semaphore cancelled :timeout 2) :to-be-truthy)))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server)))))

(cl-weave:describe "gRPC short client deadlines"
  (cl-weave:it "expires repeated short deadlines without losing the call lock"
    (dotimes (index 500)
      (let* ((deadline (+ (get-internal-real-time)
                          (max 1 (ceiling internal-time-units-per-second 1000))))
             (call (grpc-kit::%make-client-call :deadline deadline))
             (watcher (grpc-kit::%client-watch-deadline call)))
        (declare (ignorable index))
        (sb-thread:join-thread watcher)
        (cl-weave:expect (eq :deadline-exceeded (grpc-kit::client-call-state call)) :to-be-truthy)))))

(cl-weave:describe "gRPC client cancellation"
  (cl-weave:it "reports local cancellation and sends CANCEL to the server"
    (let* ((entered (sb-thread:make-semaphore)) (cancelled (sb-thread:make-semaphore))
           (server (http-kit:make-http-server
                    :transport :h2c :host "127.0.0.1" :port 0
                    :stream-handler (lambda (request stream)
                                      (declare (ignore request))
                                      (sb-thread:signal-semaphore entered)
                                      (handler-case (http-kit/http2:read-http2-stream-chunk stream)
                                        (http-kit:http-protocol-error (condition)
                                          (when (eql 8 (http-kit:http-protocol-error-http2-error-code condition))
                                            (sb-thread:signal-semaphore cancelled)))))))
           (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Wait" :kind :bidi-streaming
                                                    :request-type 'client-example :response-type 'client-example)))
               (cl-weave:expect (sb-thread:wait-on-semaphore entered :timeout 2) :to-be-truthy)
               (grpc-kit:cancel-client-call call)
               (cl-weave:expect
                (handler-case (progn (grpc-kit:client-call-receive call) nil)
                  (grpc-kit:grpc-status-error (condition) (eq :cancelled (grpc-kit:grpc-status-code condition))))
                :to-be-truthy)
               (cl-weave:expect (sb-thread:wait-on-semaphore cancelled :timeout 2) :to-be-truthy)))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server)))))

(cl-weave:describe "gRPC client wire options"
  (cl-weave:it "accepts a completed response before request half-close and round-trips gzip"
    (let ((server (http-kit:make-http-server :transport :h2c :host "127.0.0.1" :port 0
                                             :stream-handler #'client-test-server))
          (channel nil))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Early" :kind :bidi-streaming
                                                    :request-type 'client-example :response-type 'client-example)))
               (cl-weave:expect (= 42 (client-value (grpc-kit:client-call-receive call))) :to-be-truthy)
               (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Pending" :kind :bidi-streaming
                                                    :request-type 'client-example :response-type 'client-example)))
               (cl-weave:expect (= 42 (client-value (grpc-kit:client-call-receive call))) :to-be-truthy)
               (grpc-kit:cancel-client-call call)
               (cl-weave:expect
                (handler-case (progn (grpc-kit:client-call-receive call) nil)
                  (grpc-kit:grpc-status-error (condition) (eq :cancelled (grpc-kit:grpc-status-code condition))))
                :to-be-truthy))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Gzip" :kind :unary :compression "gzip"
                                                    :request-type 'client-example :response-type 'client-example)))
               (grpc-kit:client-call-send call (make-instance 'client-example :client-value 42))
               (grpc-kit:client-call-end call)
               (cl-weave:expect (= 42 (client-value (grpc-kit:client-call-receive call))) :to-be-truthy)
               (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy)))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server)))))

(cl-weave:describe "gRPC client request metadata"
  (cl-weave:it "sends timeout and encoded metadata with a caller-supplied user agent"
    (let* ((received nil) (channel nil)
          (server (http-kit:make-http-server
                   :transport :h2c :host "127.0.0.1" :port 0
                   :stream-handler (lambda (request stream)
                                     (setf received (http-kit:http-request-headers request))
                                     (http-kit/http2:write-http2-stream-headers stream :status 200)
                                     (http-kit/http2:end-http2-stream stream :trailers (list (cons "grpc-status" "0")))))))
      (unwind-protect
           (progn
             (http-kit:start-http-server server)
             (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" (http-kit:http-server-port server))))
             (let ((call (grpc-kit:open-client-call channel :path "/test.Service/Metadata" :kind :unary
                                                    :request-type 'client-example :response-type 'client-example
                                                    :deadline (+ (get-internal-real-time) (* 5 internal-time-units-per-second))
                                                    :metadata (list (cons "x-token-bin" (make-array 1 :element-type '(unsigned-byte 8) :initial-element 255))
                                                                    (cons "user-agent" "custom")))))
               (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy)
               (flet ((header (name) (let ((item (find name received :key #'http-kit:http-header-name :test #'string-equal)))
                                       (and item (http-kit:http-header-content item)))))
                 (cl-weave:expect (equal "/w" (header "x-token-bin")) :to-be-truthy)
                 (cl-weave:expect (equal "custom" (header "user-agent")) :to-be-truthy)
                 (cl-weave:expect (<= 1 (grpc-kit:decode-timeout (header "grpc-timeout")) 5000000000) :to-be-truthy))))
        (when channel (grpc-kit:close-client-channel channel))
        (http-kit:stop-http-server server))))
  (cl-weave:it "reports an unavailable connection"
    (let ((server (http-kit:make-http-server :transport :h2c :host "127.0.0.1" :port 0
                                             :stream-handler #'client-test-server))
          (port nil))
      (http-kit:start-http-server server)
      (setf port (http-kit:http-server-port server))
      (http-kit:stop-http-server server)
      (cl-weave:expect
       (handler-case (progn (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" port)) nil)
         (grpc-kit:grpc-status-error (condition) (eq :unavailable (grpc-kit:grpc-status-code condition))))
       :to-be-truthy))))
