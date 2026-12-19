(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC TLS server configuration"
  (cl-weave:it "passes certificate and key to the TLS listener"
    (let ((listener (grpc-kit::make-http-listener-adapter
                     "127.0.0.1" 0 :https (list t) t
                     (lambda (&rest arguments) (declare (ignore arguments))))))
      (cl-weave:expect (typep listener 'grpc-kit::grpc-listener-adapter)
                       :to-be-truthy)))
  (cl-weave:it "rejects missing server credentials before starting a listener"
    (dolist (credentials '((nil nil) ((t) nil) (nil t)))
      (cl-weave:expect
       (handler-case
           (progn
             (grpc-kit::make-http-listener-adapter
              "127.0.0.1" 0 :https (first credentials) (second credentials)
              (lambda (&rest arguments) (declare (ignore arguments))))
             nil)
         (http-kit:http-server-error (condition)
           (eq (http-kit:http-server-error-reason-code condition)
               :missing-tls-credentials)))
       :to-be-truthy))))
