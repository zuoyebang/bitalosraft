package utils

import (
	"fmt"
	"os"
	"time"
)

func FmtDuration(d time.Duration) string {
	if d > time.Second {
		return fmt.Sprintf("%d.%03ds", d/time.Second, d/time.Millisecond%1000)
	}
	if d > time.Millisecond {
		return fmt.Sprintf("%d.%03dms", d/time.Millisecond, d/time.Microsecond%1000)
	}
	if d > time.Microsecond {
		return fmt.Sprintf("%d.%03dus", d/time.Microsecond, d%1000)
	}
	return fmt.Sprintf("%dns", d)
}

func IsNotExist(name string) bool {
	if len(name) == 0 {
		return true
	}
	_, err := os.Stat(name)
	return err != nil && os.IsNotExist(err)
}

func IsExist(name string) bool {
	if len(name) == 0 {
		return false
	}
	_, err := os.Stat(name)
	return err == nil || !os.IsNotExist(err)
}
