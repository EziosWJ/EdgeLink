package devicesim

import (
	"fmt"
	"golang.org/x/sys/unix"
	"os"
)

func pty() (pair link, err error) {
	flags := os.O_RDWR | unix.O_NOCTTY | unix.O_NONBLOCK
	master, err := os.OpenFile("/dev/ptmx", flags, 0)
	if err != nil {
		return link{}, err
	}
	defer func() {
		if err != nil {
			master.Close()
		}
	}()
	raw, err := master.SyscallConn()
	if err != nil {
		return link{}, err
	}
	var index int
	var op error
	if err = raw.Control(func(fd uintptr) {
		index, op = unix.IoctlGetInt(int(fd), unix.TIOCGPTN)
		if op == nil {
			op = unix.IoctlSetPointerInt(int(fd), unix.TIOCSPTLCK, 0)
		}
	}); err != nil {
		return link{}, err
	}
	if op != nil {
		return link{}, op
	}
	slave, err := os.OpenFile(fmt.Sprintf("/dev/pts/%d", index), flags, 0)
	if err != nil {
		return link{}, err
	}
	defer func() {
		if err != nil {
			slave.Close()
		}
	}()
	raw, err = slave.SyscallConn()
	if err != nil {
		return link{}, err
	}
	if err = raw.Control(func(fd uintptr) {
		var term *unix.Termios
		term, op = unix.IoctlGetTermios(int(fd), unix.TCGETS)
		if op != nil {
			return
		}
		term.Iflag, term.Oflag, term.Lflag = 0, 0, 0
		term.Cc[unix.VMIN] = 1
		term.Cc[unix.VTIME] = 0
		op = unix.IoctlSetTermios(int(fd), unix.TCSETS, term)
	}); err != nil {
		return link{}, err
	}
	if op != nil {
		return link{}, op
	}
	return link{slave, master}, nil
}
