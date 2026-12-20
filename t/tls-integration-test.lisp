(in-package #:grpc-kit/test)

(defun tls-test-material ()
  (let* ((pem (uiop:run-program
               '("openssl" "ecparam" "-name" "prime256v1" "-genkey" "-noout")
               :output :string :error-output nil))
         (certificate
           (uiop:run-program
            '("openssl" "req" "-new" "-x509" "-key" "/dev/stdin" "-days" "1"
              "-subj" "/CN=localhost" "-addext" "subjectAltName=DNS:localhost,IP:127.0.0.1"
              "-addext" "basicConstraints=critical,CA:FALSE"
              "-addext" "keyUsage=critical,digitalSignature"
              "-addext" "extendedKeyUsage=serverAuth")
            :input (make-string-input-stream pem) :output :string :error-output nil))
         (key-block (find "EC PRIVATE KEY" (cl-tls-kit:pem-decode pem)
                          :key #'cl-tls-kit:pem-block-label :test #'string=))
         (cert-block (find "CERTIFICATE" (cl-tls-kit:pem-decode certificate)
                           :key #'cl-tls-kit:pem-block-label :test #'string=))
         (node (cl-tls-kit:der-decode (cl-tls-kit:pem-block-der key-block)))
         (scalar (cl-tls-kit:der-node-value (second (cl-tls-kit:der-node-children node))))
         (der (cl-tls-kit:pem-block-der cert-block)))
    (values (list der) (crypto-kit:make-ec-private-key :p256 scalar)
            (cl-tls-kit.x509:parse-certificate-der der))))

(defun tls-test-authority (port)
  (format nil "127.0.0.1:~D" port))

(defun tls-test-unavailable-p (thunk)
  (handler-case (progn (funcall thunk) nil)
    (grpc-kit:grpc-status-error (condition)
      (eq :unavailable (grpc-kit:grpc-status-code condition)))))

(cl-weave:describe "gRPC TLS integration"
  (cl-weave:it "exchanges a unary RPC with a trusted ECDSA certificate"
    (multiple-value-bind (chain key anchor) (tls-test-material)
      (let ((server (grpc-kit:make-grpc-server)) (channel nil))
        (grpc-kit:register-service server sample-service (sample-handler-table))
        (unwind-protect
             (let ((port (grpc-kit:start-grpc-server
                          server :transport :https :certificate-chain chain :private-key key)))
               (setf channel (grpc-kit:make-client-channel
                              (tls-test-authority port) :tls t :trust-anchors (list anchor)))
               (let ((call (grpc-kit:open-client-call
                            channel :path "/helloworld.Greeter/Unary" :kind :unary
                            :request-type 'rpc-sample :response-type 'rpc-sample)))
                 (grpc-kit:client-call-send call (make-instance 'rpc-sample :rpc-value 42))
                 (grpc-kit:client-call-end call)
                 (cl-weave:expect (= 42 (rpc-value (grpc-kit:client-call-receive call)))
                                  :to-be-truthy)
                 (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy)))
          (when channel (grpc-kit:close-client-channel channel))
          (when (grpc-kit::grpc-server-listener server)
            (grpc-kit::adapter-force-shutdown (grpc-kit::grpc-server-listener server)))))))
  (cl-weave:it "rejects an untrusted server certificate"
    (multiple-value-bind (chain key anchor) (tls-test-material)
      (declare (ignore anchor))
      (multiple-value-bind (other-chain other-key other-anchor) (tls-test-material)
        (declare (ignore other-chain other-key))
        (let ((server (grpc-kit:make-grpc-server)))
          (unwind-protect
               (let ((port (grpc-kit:start-grpc-server
                            server :transport :https :certificate-chain chain :private-key key)))
                 (cl-weave:expect
                  (tls-test-unavailable-p
                   (lambda () (grpc-kit:make-client-channel
                               (tls-test-authority port) :tls t :trust-anchors (list other-anchor))))
                  :to-be-truthy))
            (when (grpc-kit::grpc-server-listener server)
              (grpc-kit::adapter-force-shutdown (grpc-kit::grpc-server-listener server))))))))
  (cl-weave:it "rejects a TLS peer without the h2 ALPN protocol"
    (multiple-value-bind (chain key anchor) (tls-test-material)
      (let* ((listener (http-kit/network:open-http-tcp-listener :host "127.0.0.1"))
             (port (http-kit/network:http-network-listener-port listener))
             (wrapper (http-kit/tls:make-http-tls-server-wrapper
                       :certificate-chain chain :private-key key :session-tickets-p nil
                       :alpn-protocols '("http/1.1")))
             (thread (sb-thread:make-thread
                      (lambda ()
                        (handler-case
                            (let ((raw (http-kit/network:accept-http-tcp-stream listener :timeout 5)))
                              (unwind-protect
                                   (let ((secure (funcall wrapper raw :timeout 5)))
                                     (close secure))
                                (when (open-stream-p raw) (close raw :abort t))))
                          (error () nil))))))
        (unwind-protect
             (cl-weave:expect
              (tls-test-unavailable-p
               (lambda () (grpc-kit:make-client-channel
                           (tls-test-authority port) :tls t :trust-anchors (list anchor))))
              :to-be-truthy)
          (http-kit/network:close-http-tcp-listener listener)
          (sb-thread:join-thread thread)))))
  (cl-weave:it "joins HTTP server threads after a TLS connection closes"
    (multiple-value-bind (chain key anchor) (tls-test-material)
      (let ((server (grpc-kit:make-grpc-server))
            (channel nil)
            (before (sb-thread:list-all-threads)))
        (unwind-protect
             (progn
               (grpc-kit:register-service server sample-service (sample-handler-table))
               (let ((port (grpc-kit:start-grpc-server server :transport :https
                                                       :certificate-chain chain :private-key key)))
                 (setf channel (grpc-kit:make-client-channel
                                (tls-test-authority port) :tls t :trust-anchors (list anchor))))
               (let ((call (grpc-kit:open-client-call
                            channel :path "/helloworld.Greeter/Unary" :kind :unary
                            :request-type (quote rpc-sample) :response-type (quote rpc-sample))))
                 (grpc-kit:client-call-send call (make-instance (quote rpc-sample) :rpc-value 42))
                 (grpc-kit:client-call-end call)
                 (cl-weave:expect (= 42 (rpc-value (grpc-kit:client-call-receive call))) :to-be-truthy)
                 (cl-weave:expect (eq :end (grpc-kit:client-call-receive call)) :to-be-truthy))
               (grpc-kit:close-client-channel channel)
               (setf channel nil)
               (grpc-kit:stop-grpc-server server :graceful-timeout 1)
               (cl-weave:expect
                (null (remove-if-not
                       (lambda (thread)
                         (let ((name (sb-thread:thread-name thread)))
                           (and name (search "http server " name))))
                       (set-difference (sb-thread:list-all-threads) before)))
                :to-be-truthy))
          (when channel (grpc-kit:close-client-channel channel))
          (when (and (grpc-kit::grpc-server-listener server)
                     (not (grpc-kit::grpc-server-stopping-p server)))
            (grpc-kit:stop-grpc-server server :graceful-timeout 1)))))))
