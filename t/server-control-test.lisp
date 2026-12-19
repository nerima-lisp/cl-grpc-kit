(in-package #:grpc-kit/test)

(cl-weave:describe "server control frame limit"
  (cl-weave:it "passes the default and explicit limits to the HTTP server"
    (dolist (case '((nil 16384) ((:max-control-frames-per-second 17) 17)))
      (let ((server (grpc-kit:make-grpc-server))
            (original (symbol-function 'http-kit:make-http-server))
            (http-server nil) (channel nil))
        (unwind-protect
             (progn
               (setf (symbol-function 'http-kit:make-http-server)
                     (lambda (&rest arguments)
                       (setf http-server (apply original arguments))))
               (let ((port (apply #'grpc-kit:start-grpc-server server (first case))))
                 (setf channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~D" port)))
                 (let ((call (adapter-test-call channel "/helloworld.Greeter/Missing")))
                   (cl-weave:expect (eq :unimplemented (adapter-test-status call)) :to-be-truthy))
                 (cl-weave:expect
                  (= (second case) (http-kit::http-server-http2-max-control-frames http-server))
                  :to-be-truthy)))
          (setf (symbol-function 'http-kit:make-http-server) original)
          (when channel (grpc-kit:close-client-channel channel))
          (when (grpc-kit::grpc-server-listener server)
            (grpc-kit:stop-grpc-server server :graceful-timeout 1))))))
  (cl-weave:it "rejects invalid limits before starting a listener"
    (dolist (limit '(0 -1 nil 1.5 "10"))
      (let ((server (grpc-kit:make-grpc-server)))
        (cl-weave:expect
         (handler-case (progn (grpc-kit:start-grpc-server server :max-control-frames-per-second limit) nil)
           (type-error () t))
         :to-be-truthy)
        (cl-weave:expect (null (grpc-kit::grpc-server-listener server)) :to-be-truthy)))))
