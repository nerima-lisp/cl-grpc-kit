(in-package #:grpc-kit/test)

(cl-weave:describe "gRPC timeouts"
  (cl-weave:it "decodes every unit against fixed nanosecond values"
    (dolist (pair (quote (("1H" . 3600000000000) ("1M" . 60000000000)
                         ("1S" . 1000000000) ("1m" . 1000000)
                         ("1u" . 1000) ("1n" . 1))))
      (cl-weave:expect (= (grpc-kit:decode-timeout (car pair)) (cdr pair)) :to-be-truthy)))
  (cl-weave:it "uses the finest unit that fits"
    (cl-weave:expect (string= (grpc-kit:encode-timeout 99999999) "99999999n") :to-be-truthy)
    (cl-weave:expect (string= (grpc-kit:encode-timeout 100000001) "100001u") :to-be-truthy))
  (cl-weave:it "rejects invalid wire values"
    (dolist (text (list "0n" "123456789n" "1x" "-1S" "" "٣S"))
      (cl-weave:expect (handler-case (progn (grpc-kit:decode-timeout text) nil)
                         (grpc-kit:invalid-timeout () t)) :to-be-truthy)))
  (cl-weave:it-fuzz "bounds rounding across logarithmic scales"
      ((exponent (cl-weave:gen-integer :min 0 :max 20))
       (significand (cl-weave:gen-integer :min 1 :max 999)))
      (:trials 1000)
    (let* ((duration (min 359999996400000000000 (* significand (expt 10 exponent))))
           (decoded (grpc-kit:decode-timeout (grpc-kit:encode-timeout duration))))
      (cl-weave:expect (<= duration decoded) :to-be-truthy)
      (cl-weave:expect (<= (* decoded 100000) (* duration 100001)) :to-be-truthy))))
