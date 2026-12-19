(in-package #:grpc-kit)

(defstruct (rpc-method (:constructor %make-rpc-method))
  name path request-type response-type kind)

(defstruct (service-definition (:constructor %make-service-definition))
  name package methods)

(defun make-service-definition (name package methods)
  (check-type name string)
  (check-type package string)
  (check-type methods list)
  (unless (and (plusp (length name)) (not (find #\/ name))
               (not (find #\/ package)))
    (error "Invalid service name or package"))
  (let ((seen (make-hash-table :test (quote equal))))
    (%make-service-definition
     :name name :package package
     :methods
     (mapcar (lambda (spec)
               (destructuring-bind (method request response kind) spec
                 (unless (and (stringp method) (plusp (length method))
                              (not (find #\/ method)) (symbolp request) (symbolp response)
                              (member kind (quote (:unary :server-streaming :client-streaming :bidi-streaming))))
                   (error "Invalid RPC method definition"))
                 (when (gethash method seen) (error "Duplicate RPC method ~S" method))
                 (setf (gethash method seen) t)
                 (%make-rpc-method :name method :request-type request :response-type response
                                   :kind kind
                                   :path (format nil "/~A~A~A/~A" package
                                                 (if (plusp (length package)) "." "")
                                                 name method))))
             methods))))

(defmacro define-service (binding (name &key (package "")) &body methods)
  `(defparameter ,binding (make-service-definition ,name ,package (quote ,methods))))
