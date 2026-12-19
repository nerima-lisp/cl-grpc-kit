(require :asdf)
(asdf:load-system "cl-grpc-kit")
(load (merge-pathnames "client-cases.lisp" (uiop:ensure-directory-pathname (uiop:getenv "INTEROP_ROOT"))))

(dolist (case *interop-cases*)
  (let ((channel (grpc-kit:make-client-channel (format nil "127.0.0.1:~A" (car (last sb-ext:*posix-argv*))))))
    (unwind-protect
         (progn
           (funcall (cdr case) channel)
           (format t "PASS ~A~%" (car case))
           (finish-output))
      (grpc-kit:close-client-channel channel))))
