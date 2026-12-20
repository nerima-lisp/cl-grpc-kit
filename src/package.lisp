(in-package #:cl-user)

(defpackage #:grpc-kit
  (:use #:cl)
  (:export #:grpc-error #:grpc-status-error #:grpc-status-code #:grpc-status-message
           #:grpc-status-trailers #:status-number #:status-name #:http-status-code
           #:encode-status-message #:decode-status-message #:invalid-metadata
           #:encode-metadata-entry #:decode-metadata-entry #:invalid-timeout
           #:encode-timeout #:decode-timeout #:frame-reader #:make-frame-reader
           #:feed-frame-reader #:encode-frame #:compress-message #:decompress-message
           #:make-client-channel #:close-client-channel #:open-client-call
           #:cancel-client-call #:client-call-send #:client-call-end
           #:client-call-receive #:client-call-headers #:client-call-trailers
           #:define-service #:service-definition #:service-definition-methods
           #:rpc-method-name #:rpc-method-path #:rpc-method-kind
           #:make-grpc-server #:register-service #:start-grpc-server #:stop-grpc-server
           #:grpc-context #:grpc-context-metadata #:grpc-context-deadline #:grpc-context-peer
           #:grpc-call-cancelled-p #:grpc-call-set-headers #:grpc-call-set-trailers
           #:grpc-call-read #:grpc-call-write #:grpc-adapter-unsupported))

(defpackage #:grpc-kit/protobuf
  (:use #:cl)
  (:export #:define-message #:define-enum #:encode-message #:decode-message
           #:protobuf-error #:protobuf-decode-error #:protobuf-decode-error-reason
           #:protobuf-definition-error #:protobuf-definition-error-reason #:+absent+))
