(require :asdf)
(asdf:load-system "cl-grpc-kit")
(load (merge-pathnames "client-cases.lisp" (uiop:ensure-directory-pathname (uiop:getenv "INTEROP_ROOT"))))

(grpc-kit:define-service *server-service* ("Test" :package "interop")
  ("Unary" interop-message interop-message :unary)
  ("ServerStream" interop-message interop-message :server-streaming)
  ("ClientStream" interop-message interop-message :client-streaming)
  ("Bidi" interop-message interop-message :bidi-streaming)
  ("Bulk" interop-empty interop-message :server-streaming))

(defun bulk-server (send)
  (let ((previous (sb-ext:bytes-consed-between-gcs)) (baseline 0) (peak 0) (collections 0) (hook nil))
    (unwind-protect
         (progn
           (setf (sb-ext:bytes-consed-between-gcs) (* 4 1024 1024))
           (sb-ext:gc :full t)
           (setf baseline (sb-kernel:dynamic-usage) peak baseline
                 hook (lambda () (incf collections) (setf peak (max peak (sb-kernel:dynamic-usage)))))
           (push hook sb-ext:*after-gc-hooks*)
           (let ((bytes (make-array 1024 :element-type '(unsigned-byte 8) :initial-element 165)))
             (dotimes (index 102400)
               (funcall send (make-instance 'interop-message :message-sequence index :payload bytes))))
           (sb-ext:gc :full t)
           (format *error-output* "NFR-2 server post-GC: baseline ~D, peak ~D, increase ~D bytes, ~D collections~%"
                   baseline peak (- peak baseline) collections)
           (unless (> collections 1) (error "NFR-2 did not observe automatic collections"))
           (unless (< (- peak baseline) (* 64 1024 1024)) (error "NFR-2 server memory exceeded 64 MiB")))
      (when hook (setf sb-ext:*after-gc-hooks* (remove hook sb-ext:*after-gc-hooks*)))
      (setf (sb-ext:bytes-consed-between-gcs) previous))))

(defun server-handlers ()
  (list (cons "Unary" (lambda (context request)
                        (declare (ignore context))
                        (make-instance 'interop-message :value (1+ (value request)))))
        (cons "ServerStream" (lambda (context request send)
                               (declare (ignore context))
                               (dotimes (index 3)
                                 (funcall send (make-instance 'interop-message :value (value request)
                                                             :message-sequence index)))))
        (cons "ClientStream" (lambda (context read)
                               (declare (ignore context))
                               (make-instance 'interop-message
                                              :value (loop for request = (funcall read)
                                                           while request sum (value request)))))
        (cons "Bulk" (lambda (context request send)
                       (declare (ignore context request)) (bulk-server send)))
        (cons "Bidi" (lambda (context read send)
                       (declare (ignore context))
                       (loop for request = (funcall read) while request
                             do (funcall send (make-instance 'interop-message :value (1+ (value request)))))))))

(let* ((args (cdr sb-ext:*posix-argv*))
       (tls (string= (first args) "tls"))
       (server (grpc-kit:make-grpc-server)))
  (grpc-kit:register-service server *server-service* (server-handlers))
  (unwind-protect
       (let ((port
               (if tls
                   (let* ((cert (find "CERTIFICATE" (cl-tls-kit:pem-decode (uiop:read-file-string (second args)))
                                      :key #'cl-tls-kit:pem-block-label :test #'string=))
                          (key (find "EC PRIVATE KEY" (cl-tls-kit:pem-decode (uiop:read-file-string (third args)))
                                     :key #'cl-tls-kit:pem-block-label :test #'string=))
                          (node (cl-tls-kit:der-decode (cl-tls-kit:pem-block-der key)))
                          (scalar (cl-tls-kit:der-node-value (second (cl-tls-kit:der-node-children node)))))
                     (grpc-kit:start-grpc-server server :host "127.0.0.1" :port 0 :transport :https
                                                 :certificate-chain (list (cl-tls-kit:pem-block-der cert))
                                                 :private-key (crypto-kit:make-ec-private-key :p256 scalar)))
                   (grpc-kit:start-grpc-server server :host "127.0.0.1" :port 0 :transport :h2c))))
         (format t "PORT ~D~%" port)
         (finish-output)
         (read-line *standard-input* nil nil))
    (when (grpc-kit::grpc-server-listener server)
      (grpc-kit::adapter-force-shutdown (grpc-kit::grpc-server-listener server)))))
