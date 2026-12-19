(in-package #:grpc-kit/test)

(defun error-rpc-trailers (handler)
  (let* ((server (grpc-kit:make-grpc-server)) (trailers nil)
         (input (list (grpc-kit:encode-frame
                       (grpc-kit/protobuf:encode-message (make-instance (quote rpc-sample))))))
         (handlers (sample-handler-table))
         (adapter (grpc-kit::make-grpc-adapter
                   :headers (lambda (status headers) (declare (ignore status headers)))
                   :trailers-only (lambda (status headers) (declare (ignore status)) (setf trailers headers))
                   :trailers (lambda (headers) (setf trailers headers))
                   :read (lambda () (if input (pop input) :end))
                   :write (lambda (frame) (declare (ignore frame)))
                   :reset (lambda () nil) :cancelled (lambda () nil) :peer (lambda () nil))))
    (setf (cdr (assoc "Unary" handlers :test (function string=))) handler)
    (grpc-kit:register-service server sample-service handlers)
    (grpc-kit::serve-grpc-call server "/helloworld.Greeter/Unary"
                               (list (http-kit:make-http-header "content-type" "application/grpc")) adapter)
    trailers))

(cl-weave:describe "gRPC server status"
  (cl-weave:it "does not expose an unexpected condition's message"
    (let ((trailers (error-rpc-trailers
                     (lambda (context message) (declare (ignore context message)) (error "sensitive")))))
      (cl-weave:expect (string= "2" (cdr (assoc "grpc-status" trailers :test (function string=)))) :to-be-truthy)
      (cl-weave:expect (string= "" (cdr (assoc "grpc-message" trailers :test (function string=)))) :to-be-truthy)))
  (cl-weave:it "preserves an explicit gRPC status"
    (let ((trailers (error-rpc-trailers
                     (lambda (context message) (declare (ignore context message))
                       (error (quote grpc-kit:grpc-status-error) :code :not-found :message "missing")))))
      (cl-weave:expect (string= "5" (cdr (assoc "grpc-status" trailers :test (function string=)))) :to-be-truthy)
      (cl-weave:expect (string= "missing" (cdr (assoc "grpc-message" trailers :test (function string=)))) :to-be-truthy))))
