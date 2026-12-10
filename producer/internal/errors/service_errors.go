package errors

import "errors"

var ErrAlreadyExists = errors.New("resource or task already exists")
var ErrNotExists = errors.New("resource or task is not exists")
var ErrBadArguments = errors.New("bad arguments given")
