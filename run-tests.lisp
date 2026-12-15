(require :asdf)

(defun script-directory ()
  (make-pathname :name nil
                 :type nil
                 :defaults (or *load-truename*
                               *compile-file-truename*
                               (error "Unable to determine the script location"))))

(asdf:initialize-source-registry
 `(:source-registry
   (:tree ,(script-directory))
   :inherit-configuration))

(asdf:test-system "cl-grpc-kit")
(uiop:quit 0)
