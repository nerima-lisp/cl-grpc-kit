(in-package #:grpc-kit/test)

(grpc-kit/protobuf:define-message rpc-sample (rpc-value 1 :int32))
(grpc-kit:define-service sample-service ("Greeter" :package "helloworld")
  ("Unary" rpc-sample rpc-sample :unary)
  ("Server" rpc-sample rpc-sample :server-streaming)
  ("Client" rpc-sample rpc-sample :client-streaming)
  ("Bidi" rpc-sample rpc-sample :bidi-streaming)
  ("SayHello" rpc-sample rpc-sample :unary))

(cl-weave:describe "gRPC service definitions"
  (cl-weave:it "forms package-qualified method paths"
    (let* ((methods (grpc-kit:service-definition-methods sample-service))
           (method (find "SayHello" methods :key (function grpc-kit:rpc-method-name) :test (function string=))))
      (cl-weave:expect (string= "/helloworld.Greeter/SayHello" (grpc-kit:rpc-method-path method)) :to-be-truthy)
      (cl-weave:expect (= 5 (length methods)) :to-be-truthy))))
