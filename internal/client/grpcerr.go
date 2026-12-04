package client

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func grpcTransient(err error) bool {
	switch status.Code(err) {
	case codes.ResourceExhausted, codes.Unavailable, codes.DeadlineExceeded:
		return true
	}
	return false
}
