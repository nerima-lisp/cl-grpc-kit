(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC timeouts"
  (cl-weave:it "uses the finest unit that fits"
    (cl-weave:expect (string= (grpc-kit::encode-timeout 99999999) "99999999n") :to-be-truthy)
    (cl-weave:expect (string= (grpc-kit::encode-timeout 100000001) "100001u") :to-be-truthy))
  (cl-weave:it "rejects invalid wire values"
    (dolist (text (list "0n" "123456789n" "1x" "-1S" ""))
      (cl-weave:expect
       (handler-case (progn (grpc-kit::decode-timeout text) nil)
         (grpc-kit::invalid-timeout () t))
       :to-be-truthy)))
  (cl-weave:it-fuzz "never shortens a timeout and bounds rounding"
      ((duration (cl-weave:gen-integer :min 1 :max 359999996400000000000)))
      (:trials 500)
    (let ((decoded (grpc-kit::decode-timeout (grpc-kit::encode-timeout duration))))
      (cl-weave:expect (<= duration decoded) :to-be-truthy)
      (cl-weave:expect (<= (* decoded 100000) (* duration 100001)) :to-be-truthy))))
