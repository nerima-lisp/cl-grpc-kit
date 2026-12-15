(in-package #:grpc-kit/protobuf)

(defstruct field-definition name number type rule oneof)

(defvar *message-definitions* (make-hash-table))
(progn (defvar *enum-definitions* (make-hash-table)) (defparameter +absent+ (gensym "ABSENT")))

(defun validate-fields (fields)
  (let ((numbers (make-hash-table)) (names (make-hash-table)))
    (dolist (field fields)
      (destructuring-bind (name number type &key (rule :singular) oneof) field
        (declare (ignore type oneof))
        (unless (and (symbolp name) (integerp number)
                     (<= 1 number 536870911) (not (<= 19000 number 19999))
                     (member rule (quote (:singular :optional :repeated :map))))
          (error "Invalid protobuf field: ~S" field))
        (when (or (gethash number numbers) (gethash name names))
          (error "Duplicate protobuf field: ~S" field))
        (setf (gethash number numbers) t (gethash name names) t)))))

(defmacro define-enum (name &body values)
  (unless (and values (every (lambda (value)
                               (and (listp value) (= (length value) 2)
                                    (symbolp (first value)) (integerp (second value))))
                             values))
    (error "Invalid protobuf enum ~S" name))
  `(setf (gethash (quote ,name) *enum-definitions*) (quote ,values)))

(defmacro define-message (name &body fields)
  (validate-fields fields)
  `(progn
     (defclass ,name ()
       ,(append
         (loop for field in fields
               for field-name = (first field)
               for options = (cdddr field)
               for initial = (cond ((eq (getf options :rule) :map) (quote (make-hash-table :test (quote equal))))
                                   ((or (eq (getf options :rule) :optional) (getf options :oneof)) (quote +absent+))
                                   (t nil))
               collect `(,field-name :initarg ,(intern (symbol-name field-name) :keyword)
                                     :accessor ,field-name :initform ,initial))
         (list (quote (unknown-fields :initform nil :accessor message-unknown-fields)))))
     (setf (gethash (quote ,name) *message-definitions*)
           (list ,@(loop for field in fields
                         collect (destructuring-bind (field-name number type &key (rule :singular) oneof) field
                                   `(make-field-definition :name (quote ,field-name)
                                                           :number ,number :type (quote ,type)
                                                           :rule ,rule :oneof (quote ,oneof))))))
     (quote ,name)))
