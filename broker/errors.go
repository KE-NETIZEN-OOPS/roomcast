package broker

import "errors"

// ErrClosed is returned by a broker after Close has been called.
var ErrClosed = errors.New("broker: closed")
