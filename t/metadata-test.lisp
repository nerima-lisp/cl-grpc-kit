(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC metadata"
  (cl-weave:it "rejects reserved and uppercase names"
    (dolist (name (quote ("grpc-status" "Content-Type" "content-type" "connection")))
      (cl-weave:expect
       (handler-case (progn (grpc-kit::encode-metadata-entry name "x") nil)
         (grpc-kit::invalid-metadata () t))
       :to-be-truthy))
    (cl-weave:expect (string= (grpc-kit::encode-metadata-entry "user-agent" "test") "test") :to-be-truthy))
  (cl-weave:it "accepts padded and unpadded binary metadata"
    (cl-weave:expect (equalp (grpc-kit::decode-metadata-entry "x-bin" "AQI=")
                             (grpc-kit::decode-metadata-entry "x-bin" "AQI")) :to-be-truthy))
  (cl-weave:it-fuzz "round-trips arbitrary binary metadata"
      ((bytes (cl-weave:gen-vector (cl-weave:gen-integer :min 0 :max 255) :max-length 128)))
      (:trials 500)
    (let* ((octets (coerce bytes (quote (vector (unsigned-byte 8)))))
           (encoded (grpc-kit::encode-metadata-entry "x-bin" octets)))
      (cl-weave:expect (equalp octets (grpc-kit::decode-metadata-entry "x-bin" encoded))
                       :to-be-truthy))))
