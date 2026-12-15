(in-package #:grpc-kit/test)

(progn (cl-weave:describe "gRPC status"
  (cl-weave:it "maps HTTP errors"
    (dolist (pair (quote ((400 . :internal) (401 . :unauthenticated) (403 . :permission-denied)
                         (404 . :unimplemented) (429 . :unavailable) (502 . :unavailable)
                         (503 . :unavailable) (504 . :unavailable) (500 . :unknown) (200 . :unknown))))
      (cl-weave:expect (eq (grpc-kit::http-status-code (car pair)) (cdr pair)) :to-be-truthy)))
  (cl-weave:it "preserves malformed escapes"
    (cl-weave:expect (string= (grpc-kit::decode-status-message "%xZ%2%25") "%xZ%2%") :to-be-truthy)
    (cl-weave:expect (string= (grpc-kit::encode-status-message "%λ") "%25%CE%BB") :to-be-truthy))
  (cl-weave:it-fuzz "round-trips Unicode status messages"
      ((message (cl-weave:gen-string :alphabet "ab %λ日😀" :max-length 50)))
      (:trials 500)
    (cl-weave:expect (string= message (grpc-kit::decode-status-message
                                      (grpc-kit::encode-status-message message)))
                     :to-be-truthy))) (cl-weave:describe "invalid UTF-8 status messages" (cl-weave:it "preserves the wire message when decoded octets are invalid" (dolist (value (quote ("%FF" "%C3%28" "%ED%A0%80" "%C0%80" "%F4%90%80%80"))) (cl-weave:expect (string= (grpc-kit:decode-status-message value) value) :to-be-truthy)))))
